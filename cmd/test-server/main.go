package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	gws "github.com/gorilla/websocket"

	"agnigate-thin-client/internal/config"
	ws "agnigate-thin-client/internal/transport/websocket"
)

const (
	defaultPort = "8080"
	portEnv     = "AGNI_GATE_TEST_SERVER_PORT"
	maxMessage  = 1 << 20
)

type testServer struct {
	apiKey string
	logger *slog.Logger
	mu     sync.Mutex
	active map[*gws.Conn]struct{}
}

func main() {
	apiKey := os.Getenv(config.APIKeyEnvironmentVariable)
	if strings.TrimSpace(apiKey) == "" {
		fmt.Fprintf(os.Stderr, "set %s before starting the test server\n", config.APIKeyEnvironmentVariable)
		os.Exit(1)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	address, err := serverAddress(os.Getenv(portEnv))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	state := &testServer{apiKey: apiKey, logger: logger, active: make(map[*gws.Conn]struct{})}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", state.handleWebSocket)
	server := &http.Server{
		Addr:              address,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signalContext()
	defer stop()
	serveErr := make(chan error, 1)
	go func() {
		logger.Info("local WebSocket test server listening", "address", address, "path", "/ws")
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			serveErr <- err
		}
		close(serveErr)
	}()

	select {
	case <-ctx.Done():
	case err := <-serveErr:
		if err != nil {
			logger.Error("test server failed", "error", err)
		}
	}
	state.closeConnections()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Warn("test server shutdown failed", "error", err)
	}
}

func serverAddress(port string) (string, error) {
	if port == "" {
		port = defaultPort
	}
	parsed, err := strconv.Atoi(port)
	if err != nil || parsed < 1 || parsed > 65535 {
		return "", fmt.Errorf("%s must be a TCP port from 1 through 65535", portEnv)
	}
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(parsed)), nil
}

func (s *testServer) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	providedKey := r.Header.Get("X-API-Key")
	if subtle.ConstantTimeCompare([]byte(providedKey), []byte(s.apiKey)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	upgrader := gws.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			origin := r.Header.Get("Origin")
			if origin == "" {
				return true // Native agent clients do not send a browser Origin header.
			}
			parsed, err := url.Parse(origin)
			return err == nil && (parsed.Hostname() == "localhost" || parsed.Hostname() == "127.0.0.1" || parsed.Hostname() == "::1")
		},
	}
	connection, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	connection.SetReadLimit(maxMessage)
	s.addConnection(connection)
	defer s.removeConnection(connection)
	s.logger.Info("agent connected", "remote_address", r.RemoteAddr)

	ctx, cancel := context.WithCancel(r.Context())
	outgoing := make(chan []byte, 8)
	writerDone := make(chan struct{})
	go s.writeLoop(ctx, connection, outgoing, writerDone)

	commandData, _ := json.Marshal(ws.Message{
		Type:      ws.TypeCommand,
		CommandID: "test-refresh-config-1",
		Command:   "refresh_config",
		Payload:   json.RawMessage(`{}`),
	})
	select {
	case outgoing <- commandData:
	default:
	}

	for {
		_, data, err := connection.ReadMessage()
		if err != nil {
			break
		}
		var message ws.Message
		if err := json.Unmarshal(data, &message); err != nil {
			s.logger.Warn("received malformed agent message", "error", err)
			continue
		}
		switch message.Type {
		case ws.TypeTelemetry:
			metricCount := 0
			if message.Data != nil {
				metricCount = len(message.Data.Metrics)
			}
			s.logger.Info("received telemetry", "agent_id", message.AgentID, "message_id", message.MessageID, "timestamp", message.Timestamp, "metric_count", metricCount)
			if message.MessageID != "" {
				ack, _ := json.Marshal(ws.TelemetryAckMessage(message.AgentID, message.MessageID, time.Now()))
				select {
				case outgoing <- ack:
				default:
					s.logger.Warn("could not queue telemetry acknowledgement", "message_id", message.MessageID)
				}
			}
		case ws.TypeHeartbeat:
			s.logger.Info("received heartbeat", "agent_id", message.AgentID, "timestamp", message.Timestamp)
		case ws.TypeCommandResult:
			s.logger.Info("received command acknowledgement", "agent_id", message.AgentID, "command_id", message.CommandID, "status", message.Status, "message", message.Text)
		default:
			s.logger.Warn("received unsupported agent message", "type", message.Type)
		}
	}
	cancel()
	_ = connection.Close()
	<-writerDone
	s.logger.Info("agent disconnected", "remote_address", r.RemoteAddr)
}

func (s *testServer) writeLoop(ctx context.Context, connection *gws.Conn, outgoing <-chan []byte, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case data := <-outgoing:
			_ = connection.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := connection.WriteMessage(gws.TextMessage, data); err != nil {
				return
			}
		case <-ticker.C:
			_ = connection.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := connection.WriteMessage(gws.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (s *testServer) addConnection(connection *gws.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active[connection] = struct{}{}
}

func (s *testServer) removeConnection(connection *gws.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.active, connection)
}

func (s *testServer) closeConnections() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for connection := range s.active {
		_ = connection.Close()
	}
}
