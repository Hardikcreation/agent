// Package command validates and handles the small safe command set for Phase 1.
package command

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	ws "agnigate-thin-client/internal/transport/websocket"
)

const (
	queueSize      = 32
	maximumSeenIDs = 1024
	statusSuccess  = "success"
	statusRejected = "rejected"
	statusError    = "error"
)

var commandIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// Actions are safe operations provided by the agent lifecycle.
type Actions struct {
	RefreshConfig func(context.Context) (string, error)
	CollectNow    chan<- struct{}
	AgentStatus   func() string
}

// Sender sends command acknowledgements through the transport's single writer.
type Sender func(context.Context, ws.Message) error

// Dispatcher processes commands on one worker so network reads remain responsive.
type Dispatcher struct {
	agentID string
	logger  *slog.Logger
	send    Sender
	actions Actions
	queue   chan ws.Command
	seen    map[string]struct{}
}

// New creates a command dispatcher with bounded input and duplicate tracking.
func New(agentID string, logger *slog.Logger, sender Sender, actions Actions) (*Dispatcher, error) {
	if strings.TrimSpace(agentID) == "" {
		return nil, fmt.Errorf("agent ID must not be empty")
	}
	if logger == nil || sender == nil {
		return nil, fmt.Errorf("command logger and sender are required")
	}
	return &Dispatcher{
		agentID: agentID,
		logger:  logger,
		send:    sender,
		actions: actions,
		queue:   make(chan ws.Command, queueSize),
		seen:    make(map[string]struct{}),
	}, nil
}

// Submit queues a command without blocking the WebSocket reader.
func (d *Dispatcher) Submit(command ws.Command) error {
	select {
	case d.queue <- command:
		return nil
	default:
		ack := ws.CommandResultMessage(d.agentID, command.ID, statusError, "command queue is full", time.Now())
		_ = d.send(context.Background(), ack)
		return fmt.Errorf("command queue is full")
	}
}

// Run handles queued commands until ctx is canceled.
func (d *Dispatcher) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case command := <-d.queue:
			d.handle(ctx, command)
		}
	}
}

func (d *Dispatcher) handle(ctx context.Context, incoming ws.Command) {
	status := statusSuccess
	message := "command completed"

	switch {
	case !commandIDPattern.MatchString(incoming.ID):
		status, message = statusRejected, "command_id has an invalid format"
	case d.isDuplicate(incoming.ID):
		status, message = statusRejected, "duplicate command_id"
	case len(d.seen) >= maximumSeenIDs:
		status, message = statusError, "command deduplication capacity reached"
	default:
		d.remember(incoming.ID)
		status, message = d.execute(ctx, incoming)
	}

	ack := ws.CommandResultMessage(d.agentID, incoming.ID, status, message, time.Now())
	if err := d.send(ctx, ack); err != nil && ctx.Err() == nil {
		d.logger.Warn("failed to send command acknowledgement", "command_id", incoming.ID, "error", err)
	}
}

func (d *Dispatcher) execute(ctx context.Context, incoming ws.Command) (string, string) {
	if err := validateEmptyPayload(incoming.Payload); err != nil {
		return statusRejected, err.Error()
	}
	switch incoming.Name {
	case "refresh_config":
		if d.actions.RefreshConfig == nil {
			return statusError, "configuration refresh is unavailable"
		}
		message, err := d.actions.RefreshConfig(ctx)
		if err != nil {
			return statusError, err.Error()
		}
		return statusSuccess, message
	case "collect_now":
		if d.actions.CollectNow == nil {
			return statusError, "on-demand collection is unavailable"
		}
		select {
		case d.actions.CollectNow <- struct{}{}:
			return statusSuccess, "collection requested"
		case <-ctx.Done():
			return statusError, "agent is shutting down"
		default:
			return statusError, "collection request queue is full"
		}
	case "get_agent_status":
		if d.actions.AgentStatus == nil {
			return statusError, "agent status is unavailable"
		}
		return statusSuccess, d.actions.AgentStatus()
	default:
		return statusRejected, fmt.Sprintf("unsupported command %q", incoming.Name)
	}
}

func validateEmptyPayload(payload json.RawMessage) error {
	if len(payload) == 0 {
		return nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil || fields == nil {
		return fmt.Errorf("command payload must be an empty JSON object")
	}
	if len(fields) != 0 {
		return fmt.Errorf("command payload must not contain fields")
	}
	return nil
}

func (d *Dispatcher) isDuplicate(id string) bool {
	_, exists := d.seen[id]
	return exists
}

func (d *Dispatcher) remember(id string) {
	d.seen[id] = struct{}{}
}
