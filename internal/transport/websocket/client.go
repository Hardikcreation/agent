// Package websocket provides a reconnecting WebSocket client with a single writer per connection.
package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"agnigate-thin-client/internal/config"
)

const (
	outgoingQueueSize = 64
	incomingQueueSize = 32
	maxMessageSize    = 1 << 20
	readTimeout       = 60 * time.Second
	writeTimeout      = 10 * time.Second
	pingInterval      = 25 * time.Second
)

var ErrNotConnected = errors.New("websocket client is not connected")
var ErrQueueFull = errors.New("websocket outgoing queue is full")

type connectionSession struct {
	connection *websocket.Conn
	outgoing   chan []byte
	done       chan struct{}
	writerDone chan struct{}
}

// Client maintains a WebSocket connection and queues all writes for one writer goroutine.
type Client struct {
	url            string
	apiKey         string
	label          string
	initialBackoff time.Duration
	maximumBackoff time.Duration
	readTimeout    time.Duration
	writeTimeout   time.Duration
	pingInterval   time.Duration
	readLimit      int64
	logger         *slog.Logger
	agentID        string
	commands       chan Command
	telemetryAcks  chan TelemetryAck
	connected      chan struct{}
	mu             sync.RWMutex
	session        *connectionSession
}

// NewClient validates the legacy single-server settings and prepares a
// WebSocket client. Use NewClientForDestination for configured destinations.
func NewClient(cfg config.Config, logger *slog.Logger) (*Client, error) {
	if logger == nil {
		return nil, fmt.Errorf("websocket logger must not be nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid websocket configuration: %w", err)
	}
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, fmt.Errorf("API key is required; set %s", config.APIKeyEnvironmentVariable)
	}
	return newClient(cfg.ServerURL, cfg.APIKey, "default", cfg.AgentID,
		time.Duration(cfg.ReconnectInitialSeconds)*time.Second,
		time.Duration(cfg.ReconnectMaximumSeconds)*time.Second, logger), nil
}

// NewClientForDestination validates one destination's connection settings and
// prepares a WebSocket client identified by the destination name in logs.
func NewClientForDestination(agentID string, destination config.Destination, logger *slog.Logger) (*Client, error) {
	if logger == nil {
		return nil, fmt.Errorf("websocket logger must not be nil")
	}
	if err := destination.Validate(); err != nil {
		return nil, fmt.Errorf("invalid destination %q: %w", destination.Name, err)
	}
	if strings.TrimSpace(destination.APIKey) == "" {
		return nil, fmt.Errorf("destination %q requires an API key; set %s or %s",
			destination.Name,
			config.DestinationAPIKeyEnvironmentVariable(destination.Name),
			config.APIKeyEnvironmentVariable)
	}
	return newClient(destination.ServerURL, destination.APIKey, destination.Name, agentID,
		time.Duration(destination.ReconnectInitialSeconds)*time.Second,
		time.Duration(destination.ReconnectMaximumSeconds)*time.Second, logger), nil
}

func newClient(url, apiKey, label, agentID string, initialBackoff, maximumBackoff time.Duration, logger *slog.Logger) *Client {
	return &Client{
		url:            url,
		apiKey:         apiKey,
		label:          label,
		initialBackoff: initialBackoff,
		maximumBackoff: maximumBackoff,
		readTimeout:    readTimeout,
		writeTimeout:   writeTimeout,
		pingInterval:   pingInterval,
		readLimit:      maxMessageSize,
		logger:         logger,
		agentID:        agentID,
		commands:       make(chan Command, incomingQueueSize),
		telemetryAcks:  make(chan TelemetryAck, incomingQueueSize),
		connected:      make(chan struct{}, 1),
	}
}

// Label returns the destination name used to identify this client in logs.
func (c *Client) Label() string { return c.label }

// Commands returns validated commands received from the server.
func (c *Client) Commands() <-chan Command { return c.commands }

// TelemetryAcks returns message IDs acknowledged by the server.
func (c *Client) TelemetryAcks() <-chan TelemetryAck { return c.telemetryAcks }

// Connections signals a successful connection. Signals may coalesce while unread.
func (c *Client) Connections() <-chan struct{} { return c.connected }

// IsConnected reports whether a current connection session is available for sends.
func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.session == nil {
		return false
	}
	select {
	case <-c.session.done:
		return false
	default:
		return true
	}
}

// Send enqueues a JSON message for the current connection's single writer.
func (c *Client) Send(ctx context.Context, message Message) error {
	if message.Type != TypeTelemetry && message.Type != TypeHeartbeat && message.Type != TypeCommandResult {
		return fmt.Errorf("unsupported outbound message type %q", message.Type)
	}
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode outbound websocket message: %w", err)
	}

	c.mu.RLock()
	session := c.session
	if session == nil {
		c.mu.RUnlock()
		return ErrNotConnected
	}
	select {
	case session.outgoing <- data:
		c.mu.RUnlock()
		return nil
	case <-session.done:
		c.mu.RUnlock()
		return ErrNotConnected
	case <-ctx.Done():
		c.mu.RUnlock()
		return ctx.Err()
	default:
		c.mu.RUnlock()
		return ErrQueueFull
	}
}

// Run connects, reads server commands, and retries failed connections until canceled.
func (c *Client) Run(ctx context.Context) error {
	backoff := c.initialBackoff
	for ctx.Err() == nil {
		connection, response, err := c.dial(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			status := 0
			if response != nil {
				status = response.StatusCode
			}
			// Dial errors can contain the full URL, including sensitive query values.
			c.logger.Warn("websocket connection failed", "destination", c.label, "status_code", status)
			if !waitContext(ctx, jitter(backoff)) {
				return nil
			}
			backoff = nextBackoff(backoff, c.maximumBackoff)
			continue
		}

		c.logger.Info("websocket connected", "destination", c.label)
		session := &connectionSession{
			connection: connection,
			outgoing:   make(chan []byte, outgoingQueueSize),
			done:       make(chan struct{}),
			writerDone: make(chan struct{}),
		}
		c.setSession(session)
		select {
		case c.connected <- struct{}{}:
		default:
		}

		backoff = c.initialBackoff
		go c.writeLoop(ctx, session)
		c.readLoop(ctx, session)
		c.clearSession(session)
		close(session.done)
		_ = connection.Close()
		<-session.writerDone
		if ctx.Err() != nil {
			return nil
		}
		c.logger.Warn("websocket disconnected; reconnecting", "destination", c.label)
		if !waitContext(ctx, jitter(backoff)) {
			return nil
		}
		backoff = nextBackoff(backoff, c.maximumBackoff)
	}
	return nil
}

func (c *Client) dial(ctx context.Context) (*websocket.Conn, *http.Response, error) {
	requestHeader := http.Header{}
	requestHeader.Set("X-API-Key", c.apiKey)
	connection, response, err := websocket.DefaultDialer.DialContext(ctx, c.url, requestHeader)
	if err != nil {
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		return nil, response, err
	}
	connection.SetReadLimit(c.readLimit)
	_ = connection.SetReadDeadline(time.Now().Add(c.readTimeout))
	connection.SetPongHandler(func(string) error {
		return connection.SetReadDeadline(time.Now().Add(c.readTimeout))
	})
	return connection, response, nil
}

func (c *Client) readLoop(ctx context.Context, session *connectionSession) {
	closed := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = session.connection.Close()
		case <-closed:
		}
	}()
	defer close(closed)

	for {
		_, data, err := session.connection.ReadMessage()
		if err != nil {
			return
		}
		_ = session.connection.SetReadDeadline(time.Now().Add(c.readTimeout))
		var envelope Message
		if err := json.Unmarshal(data, &envelope); err != nil {
			c.logger.Warn("ignored invalid websocket message", "error", err)
			continue
		}
		switch envelope.Type {
		case TypeCommand:
			command, err := DecodeCommand(data)
			if err != nil {
				c.logger.Warn("ignored invalid websocket message", "error", err)
				continue
			}
			select {
			case c.commands <- command:
			case <-ctx.Done():
				return
			default:
				c.logger.Warn("dropped websocket command because command queue is full", "command_id", command.ID)
			}
		case TypeTelemetryAck:
			ack, err := DecodeTelemetryAck(data, c.agentID)
			if err != nil {
				c.logger.Warn("ignored invalid telemetry acknowledgement", "error", err)
				continue
			}
			select {
			case c.telemetryAcks <- ack:
			case <-ctx.Done():
				return
			default:
				c.logger.Warn("dropped telemetry acknowledgement because acknowledgement queue is full")
			}
		default:
			c.logger.Warn("ignored unsupported websocket message", "type", envelope.Type)
		}
	}
}

func (c *Client) writeLoop(ctx context.Context, session *connectionSession) {
	defer close(session.writerDone)
	ticker := time.NewTicker(c.pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-session.done:
			return
		case data := <-session.outgoing:
			_ = session.connection.SetWriteDeadline(time.Now().Add(c.writeTimeout))
			if err := session.connection.WriteMessage(websocket.TextMessage, data); err != nil {
				c.logger.Warn("websocket write failed", "error", err)
				_ = session.connection.Close()
				return
			}
		case <-ticker.C:
			_ = session.connection.SetWriteDeadline(time.Now().Add(c.writeTimeout))
			if err := session.connection.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.logger.Warn("websocket ping failed", "error", err)
				_ = session.connection.Close()
				return
			}
		}
	}
}

func (c *Client) setSession(session *connectionSession) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.session = session
}

func (c *Client) clearSession(session *connectionSession) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session == session {
		c.session = nil
	}
}

func waitContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func jitter(base time.Duration) time.Duration {
	factor := 0.8 + rand.Float64()*0.4
	return time.Duration(float64(base) * factor)
}

func nextBackoff(current, maximum time.Duration) time.Duration {
	if current >= maximum/2 {
		return maximum
	}
	return current * 2
}
