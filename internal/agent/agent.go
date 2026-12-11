// Package agent coordinates collectors, schedules, commands, and WebSocket transports.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"agnigate-thin-client/internal/collector"
	"agnigate-thin-client/internal/collector/cpu"
	"agnigate-thin-client/internal/collector/disk"
	"agnigate-thin-client/internal/collector/memory"
	"agnigate-thin-client/internal/collector/network"
	"agnigate-thin-client/internal/collector/system"
	"agnigate-thin-client/internal/command"
	"agnigate-thin-client/internal/config"
	"agnigate-thin-client/internal/scheduler"
	"agnigate-thin-client/internal/storage"
	ws "agnigate-thin-client/internal/transport/websocket"
)

// destination binds one WebSocket client to its own durable queue, delivery
// loop, and delivery status. Each destination is fully independent: a failure
// of one destination never blocks another.
type destination struct {
	name           string
	agentID        string
	config         config.Destination
	client         *ws.Client
	queue          *storage.Queue
	wake           chan struct{}
	logger         *slog.Logger
	submit         func(ws.Command) error
	statusMu       sync.Mutex
	lastDelivery   string
	lastDeliveryAt time.Time
	storageMu      sync.Mutex
	storageWarning string
}

// Agent owns the runtime dependencies for one endpoint agent process.
type Agent struct {
	config       config.Config
	configPath   string
	logger       *slog.Logger
	destinations []*destination
	collectors   []collector.Collector
	collectNow   chan struct{}
	dispatcher   *command.Dispatcher
	warningMu    sync.Mutex
	lastWarning  string
}

// destinationFromConfig prepares the runtime for one configured destination.
func destinationFromConfig(agentID string, cfg config.Destination, logger *slog.Logger) (*destination, error) {
	client, err := ws.NewClientForDestination(agentID, cfg, logger)
	if err != nil {
		return nil, err
	}
	queue, err := storage.Open(cfg.QueueDirectory, storage.Limits{
		MaximumBytes: cfg.QueueMaximumBytes, MaximumRecords: cfg.QueueMaximumRecords,
		Retention: time.Duration(cfg.QueueRetentionHours) * time.Hour,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry queue for %s: %w", cfg.Name, err)
	}
	return &destination{
		name:    cfg.Name,
		agentID: agentID,
		config:  cfg,
		client:  client,
		queue:   queue,
		wake:    make(chan struct{}, 1),
		logger:  logger,
	}, nil
}

// New validates dependencies and registers the initial system collector.
func New(cfg config.Config, configPath string, logger *slog.Logger) (*Agent, error) {
	if logger == nil {
		return nil, fmt.Errorf("agent logger must not be nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid agent configuration: %w", err)
	}
	enabled := cfg.EnabledDestinations()
	if len(enabled) == 0 {
		return nil, fmt.Errorf("at least one enabled destination is required")
	}
	var destinations []*destination
	for _, destinationConfig := range enabled {
		destination, err := destinationFromConfig(cfg.AgentID, destinationConfig, logger)
		if err != nil {
			return nil, err
		}
		destinations = append(destinations, destination)
	}
	agent := &Agent{
		config:       cfg,
		configPath:   configPath,
		logger:       logger,
		destinations: destinations,
		collectors: []collector.Collector{
			system.Collector{},
			cpu.NewCollector(),
			memory.NewCollector(),
			disk.NewCollector(),
			network.NewCollector(),
		},
		collectNow: make(chan struct{}, 1),
	}
	dispatcher, err := command.New(cfg.AgentID, logger, agent.sendCommandResult, command.Actions{
		RefreshConfig: agent.refreshConfig,
		CollectNow:    agent.collectNow,
		AgentStatus:   agent.status,
	})
	if err != nil {
		return nil, err
	}
	agent.dispatcher = dispatcher
	for _, destination := range destinations {
		destination.submit = dispatcher.Submit
	}
	return agent, nil
}

// Run starts all runtime loops and waits for cancellation or a fatal loop error.
func (a *Agent) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	workers := []func(context.Context) error{
		a.dispatcher.Run,
		a.runTelemetrySchedule,
		a.runHeartbeatSchedule,
		a.runRequestedCollections,
	}
	for _, destination := range a.destinations {
		workers = append(workers, destination.client.Run, destination.runDelivery, destination.forwardCommands)
	}
	errCh := make(chan error, len(workers))
	var wait sync.WaitGroup
	for _, worker := range workers {
		wait.Add(1)
		go func(worker func(context.Context) error) {
			defer wait.Done()
			if err := worker(runCtx); err != nil {
				select {
				case errCh <- err:
				default:
				}
				cancel()
			}
		}(worker)
	}

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-errCh:
	}
	cancel()
	wait.Wait()
	if runErr != nil {
		return runErr
	}
	return nil
}

func (a *Agent) runTelemetrySchedule(ctx context.Context) error {
	interval := time.Duration(a.config.TelemetryIntervalSeconds) * time.Second
	return scheduler.Run(ctx, interval, func(ctx context.Context) error {
		return a.collectAndSend(ctx)
	}, a.logTaskError("telemetry"))
}

func (a *Agent) runHeartbeatSchedule(ctx context.Context) error {
	interval := time.Duration(a.config.HeartbeatIntervalSeconds) * time.Second
	return scheduler.Run(ctx, interval, func(ctx context.Context) error {
		message := ws.HeartbeatMessage(a.config.AgentID, time.Now())
		var failures []error
		for _, destination := range a.destinations {
			if !destination.client.IsConnected() {
				continue
			}
			if err := destination.client.Send(ctx, message); err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", destination.name, err))
			}
		}
		return errors.Join(failures...)
	}, a.logTaskError("heartbeat"))
}

func (a *Agent) runRequestedCollections(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-a.collectNow:
			if err := a.collectAndSend(ctx); err != nil {
				a.logger.Warn("on-demand telemetry collection failed", "error", err)
			}
		}
	}
}

// collectAndSend collects telemetry once and stores the same payload in every
// destination's independent queue. Telemetry is never collected per destination.
func (a *Agent) collectAndSend(ctx context.Context) error {
	snapshot, err := CollectSnapshot(ctx, a.config.AgentID, a.collectors)
	a.logCollectionStatus(err)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if snapshot.Hostname == "" || snapshot.OperatingSystem == "" || snapshot.Architecture == "" {
		return fmt.Errorf("cannot send telemetry without complete system identity")
	}
	messageID, err := storage.NewMessageID()
	if err != nil {
		return err
	}
	message := ws.TelemetryMessageWithID(a.config.AgentID, messageID, snapshot.CollectedAt, snapshot)
	payload, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode telemetry: %w", err)
	}
	var failures []error
	for _, destination := range a.destinations {
		if _, err := destination.queue.Enqueue(messageID, snapshot.CollectedAt, payload); err != nil {
			destination.logStorageFailure("store telemetry", err)
			failures = append(failures, fmt.Errorf("%s: %w", destination.name, err))
			continue
		}
		count, size, statsErr := destination.queue.Stats()
		if statsErr == nil {
			destination.logStorageRecovered()
			a.logger.Info("telemetry queued", "destination", destination.name, "message_id", messageID, "queue_records", count, "queue_bytes", size)
		} else {
			destination.logStorageFailure("read queue size", statsErr)
		}
		destination.wakeDelivery()
	}
	return errors.Join(failures...)
}

// status summarizes connectivity and pending records for every destination.
func (a *Agent) status() string {
	parts := make([]string, 0, len(a.destinations))
	for _, destination := range a.destinations {
		parts = append(parts, destination.statusSummary())
	}
	return strings.Join(parts, ";")
}

func (d *destination) statusSummary() string {
	connected := "false"
	if d.client.IsConnected() {
		connected = "true"
	}
	pending := 0
	if count, _, err := d.queue.Stats(); err == nil {
		pending = count
	}
	d.statusMu.Lock()
	delivery := d.lastDelivery
	d.statusMu.Unlock()
	if delivery == "" {
		delivery = "none"
	}
	return fmt.Sprintf("%s: connected=%s, last_delivery=%s, pending_records=%d", d.name, connected, delivery, pending)
}

func (d *destination) recordDelivery(state string) {
	d.statusMu.Lock()
	defer d.statusMu.Unlock()
	d.lastDelivery = state
	d.lastDeliveryAt = time.Now()
}

func (d *destination) wakeDelivery() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// forwardCommands feeds server commands from this destination's connection
// into the shared dispatcher. The dispatcher's deduplication keeps a command
// issued by both NMS servers from executing twice.
func (d *destination) forwardCommands(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case incoming := <-d.client.Commands():
			if err := d.submit(incoming); err != nil {
				d.logger.Warn("command was not queued", "destination", d.name, "command_id", incoming.ID, "error", err)
			}
		}
	}
}

// runDelivery retries the oldest stored telemetry for this destination until
// its own server acknowledges the message ID. Reconnection of the WebSocket
// client is handled by the client itself with independent exponential backoff.
func (d *destination) runDelivery(ctx context.Context) error {
	check := time.NewTicker(250 * time.Millisecond)
	defer check.Stop()
	var inFlight string
	var retryAt time.Time
	backoff := time.Duration(d.config.ReconnectInitialSeconds) * time.Second
	maximum := time.Duration(d.config.ReconnectMaximumSeconds) * time.Second
	for {
		select {
		case <-ctx.Done():
			return nil
		case ack := <-d.client.TelemetryAcks():
			removed, err := d.acknowledgeTelemetry(inFlight, ack)
			if err != nil {
				d.logger.Warn("ignored invalid telemetry acknowledgement", "destination", d.name, "error", err)
				continue
			}
			if !removed {
				d.logger.Warn("ignored telemetry acknowledgement without matching pending message", "destination", d.name, "message_id", ack.MessageID)
				continue
			}
			d.logStorageRecovered()
			d.logger.Info("telemetry delivered", "destination", d.name, "message_id", ack.MessageID)
			d.recordDelivery("success")
			inFlight = ""
			retryAt = time.Time{}
			backoff = time.Duration(d.config.ReconnectInitialSeconds) * time.Second
			d.wakeDelivery()
		case <-d.client.Connections():
			inFlight = ""
			retryAt = time.Time{}
		case <-d.wake:
		case <-check.C:
			if !d.client.IsConnected() {
				inFlight = ""
				retryAt = time.Time{}
				continue
			}
			if inFlight != "" && time.Now().Before(retryAt) {
				continue
			}
			if inFlight != "" && !time.Now().Before(retryAt) {
				d.logger.Warn("telemetry acknowledgement timed out; retrying", "destination", d.name, "message_id", inFlight)
			}
		}
		if !d.client.IsConnected() || (!retryAt.IsZero() && time.Now().Before(retryAt)) {
			continue
		}
		pending, err := d.queue.Pending()
		if err != nil {
			d.logStorageFailure("read telemetry queue", err)
			continue
		}
		if len(pending) == 0 {
			inFlight = ""
			continue
		}
		record := pending[0]
		var message ws.Message
		if err := json.Unmarshal(record.Payload, &message); err != nil {
			d.logStorageFailure(fmt.Sprintf("decode queue record %s", record.ID), err)
			// Keep the record until retention expires rather than discarding unacknowledged data.
			inFlight = record.ID
			retryAt = time.Now().Add(maximum)
			continue
		}
		if err := d.client.Send(ctx, message); err != nil {
			if errors.Is(err, ws.ErrNotConnected) {
				continue
			}
			d.recordDelivery("failed")
			if !errors.Is(err, ws.ErrQueueFull) {
				d.logger.Warn("telemetry delivery attempt failed", "destination", d.name, "message_id", record.ID, "error", err)
			}
			retryAt = time.Now().Add(backoff)
			backoff *= 2
			if backoff > maximum {
				backoff = maximum
			}
			continue
		}
		inFlight = record.ID
		retryAt = time.Now().Add(backoff)
		backoff *= 2
		if backoff > maximum {
			backoff = maximum
		}
	}
}

// acknowledgeTelemetry removes only the currently in-flight record for this
// destination after a fully validated acceptance from this agent's server.
func (d *destination) acknowledgeTelemetry(inFlight string, ack ws.TelemetryAck) (bool, error) {
	if ack.Type != ws.TypeTelemetryAck {
		return false, fmt.Errorf("type must be %q", ws.TypeTelemetryAck)
	}
	if ack.AgentID != d.agentID {
		return false, fmt.Errorf("agent_id does not match this agent")
	}
	if strings.TrimSpace(ack.MessageID) == "" {
		return false, fmt.Errorf("message_id is required")
	}
	if strings.TrimSpace(ack.MessageID) != ack.MessageID {
		return false, fmt.Errorf("message_id must not contain surrounding whitespace")
	}
	if ack.Status != "accepted" {
		return false, fmt.Errorf("status must be %q", "accepted")
	}
	if inFlight == "" || ack.MessageID != inFlight {
		return false, nil
	}
	return d.queue.Acknowledge(ack.MessageID)
}

func (d *destination) logStorageFailure(operation string, err error) {
	message := operation + ": " + err.Error()
	d.storageMu.Lock()
	defer d.storageMu.Unlock()
	if message == d.storageWarning {
		return
	}
	d.storageWarning = message
	d.logger.Error("telemetry storage problem", "destination", d.name, "operation", operation, "error", err)
}

func (d *destination) logStorageRecovered() {
	d.storageMu.Lock()
	defer d.storageMu.Unlock()
	if d.storageWarning == "" {
		return
	}
	d.storageWarning = ""
	d.logger.Info("telemetry storage recovered", "destination", d.name)
}

// logCollectionStatus warns once for each continuous failure state and reports recovery.
func (a *Agent) logCollectionStatus(err error) {
	message := ""
	if err != nil {
		message = err.Error()
	}

	a.warningMu.Lock()
	defer a.warningMu.Unlock()
	previous := a.lastWarning
	a.lastWarning = message
	switch {
	case message != "" && message != previous:
		a.logger.Warn("telemetry collection completed with failures", "error", message)
	case message == "" && previous != "":
		a.logger.Info("telemetry collectors recovered")
	}
}

// sendCommandResult delivers a command acknowledgement to every connected
// destination so the NMS server that issued the command receives the result.
func (a *Agent) sendCommandResult(ctx context.Context, ack ws.Message) error {
	var failures []error
	delivered := false
	for _, destination := range a.destinations {
		if err := destination.client.Send(ctx, ack); err != nil {
			if !errors.Is(err, ws.ErrNotConnected) && !errors.Is(err, ws.ErrQueueFull) {
				a.logger.Warn("failed to send command acknowledgement", "destination", destination.name, "command_id", ack.CommandID, "error", err)
			}
			failures = append(failures, fmt.Errorf("%s: %w", destination.name, err))
			continue
		}
		delivered = true
	}
	if delivered {
		return nil
	}
	return errors.Join(failures...)
}

func (a *Agent) logTaskError(name string) func(error) {
	return func(err error) {
		a.logger.Warn("scheduled task failed", "task", name, "error", err)
	}
}

func (a *Agent) refreshConfig(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if a.configPath == "" {
		return "", fmt.Errorf("configuration path is unavailable")
	}
	refreshed, err := config.Load(a.configPath)
	if err != nil {
		return "", fmt.Errorf("reload configuration: %w", err)
	}
	if refreshed.AgentID != a.config.AgentID || !destinationsEqual(refreshed.Destinations, a.config.Destinations) {
		return "", fmt.Errorf("identity or server settings changed; restart the agent to apply them")
	}
	return "configuration is valid; restart the agent to apply changed settings", nil
}

// destinationsEqual compares destinations ignoring enabled flags so a
// reloaded configuration only reports an identity change for connection changes.
func destinationsEqual(a, b []config.Destination) bool {
	if len(a) != len(b) {
		return false
	}
	sortedA := append([]config.Destination(nil), a...)
	sortedB := append([]config.Destination(nil), b...)
	sort.Slice(sortedA, func(i, j int) bool { return sortedA[i].Name < sortedA[j].Name })
	sort.Slice(sortedB, func(i, j int) bool { return sortedB[i].Name < sortedB[j].Name })
	for index := range sortedA {
		if sortedA[index].Name != sortedB[index].Name || sortedA[index].ServerURL != sortedB[index].ServerURL {
			return false
		}
	}
	return true
}
