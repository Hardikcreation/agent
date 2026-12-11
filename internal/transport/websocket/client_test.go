package websocket

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"agnigate-thin-client/internal/config"
)

func websocketTestConfig(serverURL, apiKey string) config.Config {
	return config.Config{
		AgentName:                 "test-agent",
		AgentID:                   "test-agent-id",
		ServerURL:                 strings.Replace(serverURL, "http://", "ws://", 1),
		APIKey:                    apiKey,
		MonitoringIntervalSeconds: 30,
		TelemetryIntervalSeconds:  30,
		HeartbeatIntervalSeconds:  15,
		ReconnectInitialSeconds:   1,
		ReconnectMaximumSeconds:   30,
		LogLevel:                  "debug",
	}
}

func newTestClient(t *testing.T, cfg config.Config) *Client {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(new(strings.Builder), nil))
	client, err := NewClient(cfg, logger)
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	client.initialBackoff = 10 * time.Millisecond
	client.maximumBackoff = 30 * time.Millisecond
	return client
}

func newLocalTestServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for test server: %v", err)
	}
	server := &httptest.Server{Config: &http.Server{Handler: handler}, Listener: listener}
	server.Start()
	return server
}

func TestClientConnectsAuthenticatesAndSends(t *testing.T) {
	gotMessage := make(chan Message, 1)
	upgrader := gws.Upgrader{}
	server := newLocalTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-API-Key"); got != "test-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		_, data, err := connection.ReadMessage()
		if err == nil {
			var message Message
			if json.Unmarshal(data, &message) == nil {
				gotMessage <- message
				ack, _ := json.Marshal(TelemetryAckMessage("test-agent-id", "ack-test-id", time.Now()))
				_ = connection.WriteMessage(gws.TextMessage, ack)
			}
		}
	}))
	defer server.Close()

	client := newTestClient(t, websocketTestConfig(server.URL, "test-secret"))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- client.Run(ctx) }()

	select {
	case <-client.Connections():
	case <-time.After(time.Second):
		cancel()
		t.Fatal("client did not connect")
	}
	if err := client.Send(context.Background(), HeartbeatMessage("test-agent-id", time.Now())); err != nil {
		cancel()
		t.Fatalf("Send() error = %v", err)
	}
	select {
	case message := <-gotMessage:
		if message.Type != TypeHeartbeat || message.AgentID != "test-agent-id" {
			t.Fatalf("received message = %+v", message)
		}
	case <-time.After(time.Second):
		t.Fatal("server did not receive the heartbeat")
	}
	select {
	case ack := <-client.TelemetryAcks():
		if ack.MessageID != "ack-test-id" || ack.AgentID != "test-agent-id" || ack.Status != "accepted" {
			t.Fatalf("telemetry acknowledgement = %+v", ack)
		}
	case <-time.After(time.Second):
		t.Fatal("client did not deliver telemetry acknowledgement")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("client did not stop after cancellation")
	}
}

func TestClientRejectsInvalidAPIKey(t *testing.T) {
	server := newLocalTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer server.Close()
	client := newTestClient(t, websocketTestConfig(server.URL, "wrong-key"))
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if err := client.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	select {
	case <-client.Connections():
		t.Fatal("client connected with an invalid API key")
	default:
	}
}

func TestClientStopsWhenServerUnavailable(t *testing.T) {
	server := newLocalTestServer(t, http.NotFoundHandler())
	url := server.URL
	server.Close()
	client := newTestClient(t, websocketTestConfig(url, "test-secret"))
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if err := client.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestClientReconnectsAfterDisconnect(t *testing.T) {
	var connections atomic.Int32
	accepted := make(chan struct{}, 4)
	upgrader := gws.Upgrader{}
	server := newLocalTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		count := connections.Add(1)
		accepted <- struct{}{}
		if count == 1 {
			_ = connection.Close()
			return
		}
		defer connection.Close()
		_, _, _ = connection.ReadMessage()
	}))
	defer server.Close()
	client := newTestClient(t, websocketTestConfig(server.URL, "test-secret"))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := connections.Load(); got < 2 {
		t.Fatalf("connection attempts accepted = %d, want at least 2", got)
	}
}

func TestClientReconnectsAfterReadTimeout(t *testing.T) {
	var connections atomic.Int32
	upgrader := gws.Upgrader{}
	server := newLocalTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		connections.Add(1)
		defer connection.Close()
		_, _, _ = connection.ReadMessage()
	}))
	defer server.Close()
	client := newTestClient(t, websocketTestConfig(server.URL, "test-secret"))
	client.readTimeout = 40 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Millisecond)
	defer cancel()
	if err := client.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := connections.Load(); got < 2 {
		t.Fatalf("connections after read timeout = %d, want reconnect", got)
	}
}

func TestClientIgnoresMalformedMessageAndReadsCommand(t *testing.T) {
	upgrader := gws.Upgrader{}
	server := newLocalTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		_ = connection.WriteMessage(gws.TextMessage, []byte(`not-json`))
		_ = connection.WriteMessage(gws.TextMessage, []byte(`{"type":"command","command_id":"cmd-1","command":"collect_now"}`))
		_, _, _ = connection.ReadMessage()
	}))
	defer server.Close()
	client := newTestClient(t, websocketTestConfig(server.URL, "test-secret"))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- client.Run(ctx) }()
	select {
	case command := <-client.Commands():
		if command.ID != "cmd-1" || command.Name != "collect_now" {
			t.Fatalf("received command = %+v", command)
		}
	case <-time.After(time.Second):
		t.Fatal("client did not deliver the valid command")
	}
	cancel()
	<-done
}

func TestClientEnforcesMessageSizeLimit(t *testing.T) {
	var connections atomic.Int32
	upgrader := gws.Upgrader{}
	server := newLocalTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		connections.Add(1)
		defer connection.Close()
		_ = connection.WriteMessage(gws.TextMessage, []byte(strings.Repeat("x", 1024)))
		_, _, _ = connection.ReadMessage()
	}))
	defer server.Close()
	client := newTestClient(t, websocketTestConfig(server.URL, "test-secret"))
	client.readLimit = 128
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := client.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := connections.Load(); got < 2 {
		t.Fatalf("connections after oversized message = %d, want reconnect", got)
	}
}
