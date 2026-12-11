package command

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	ws "agnigate-thin-client/internal/transport/websocket"
)

func newTestDispatcher(t *testing.T, actions Actions) (*Dispatcher, <-chan ws.Message) {
	t.Helper()
	acks := make(chan ws.Message, 8)
	dispatcher, err := New("agent-1", slog.New(slog.NewTextHandler(new(strings.Builder), nil)), func(_ context.Context, message ws.Message) error {
		acks <- message
		return nil
	}, actions)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return dispatcher, acks
}

func submitAndWait(t *testing.T, dispatcher *Dispatcher, acks <-chan ws.Message, command ws.Command) ws.Message {
	t.Helper()
	if err := dispatcher.Submit(command); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = dispatcher.Run(ctx)
		close(done)
	}()
	select {
	case ack := <-acks:
		cancel()
		<-done
		return ack
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("command acknowledgement not received")
		return ws.Message{}
	}
}

func TestDispatcherHandlesSupportedCommands(t *testing.T) {
	collectNow := make(chan struct{}, 1)
	dispatcher, acks := newTestDispatcher(t, Actions{
		RefreshConfig: func(context.Context) (string, error) { return "configuration refreshed", nil },
		CollectNow:    collectNow,
		AgentStatus:   func() string { return "connected" },
	})
	tests := []struct {
		id, name, want string
	}{
		{"r1", "refresh_config", "configuration refreshed"},
		{"c1", "collect_now", "collection requested"},
		{"s1", "get_agent_status", "connected"},
	}
	for _, tt := range tests {
		ack := submitAndWait(t, dispatcher, acks, ws.Command{ID: tt.id, Name: tt.name})
		if ack.Type != ws.TypeCommandResult || ack.Status != statusSuccess || ack.Text != tt.want {
			t.Errorf("ack for %s = %+v", tt.name, ack)
		}
	}
	select {
	case <-collectNow:
	default:
		t.Error("collect_now did not request a collection")
	}
}

func TestDispatcherRejectsUnsupportedInvalidAndDuplicateCommands(t *testing.T) {
	dispatcher, acks := newTestDispatcher(t, Actions{AgentStatus: func() string { return "ok" }})
	for _, test := range []struct {
		command ws.Command
		status  string
	}{
		{ws.Command{ID: "unsupported-1", Name: "run_shell"}, statusRejected},
		{ws.Command{ID: "contains spaces", Name: "collect_now"}, statusRejected},
		{ws.Command{ID: "duplicate-1", Name: "get_agent_status"}, statusSuccess},
		{ws.Command{ID: "duplicate-1", Name: "get_agent_status"}, statusRejected},
	} {
		ack := submitAndWait(t, dispatcher, acks, test.command)
		if ack.Status != test.status {
			t.Errorf("ack for %+v status = %q, want %q", test.command, ack.Status, test.status)
		}
	}
}

func TestDispatcherRejectsUnexpectedPayload(t *testing.T) {
	dispatcher, acks := newTestDispatcher(t, Actions{AgentStatus: func() string { return "ok" }})
	ack := submitAndWait(t, dispatcher, acks, ws.Command{ID: "payload-1", Name: "get_agent_status", Payload: []byte(`{"extra":true}`)})
	if ack.Text != "command payload must not contain fields" || ack.Status != statusRejected {
		t.Fatalf("ack = %+v, want rejected payload", ack)
	}
}
