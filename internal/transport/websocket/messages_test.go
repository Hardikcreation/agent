package websocket

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestDecodeCommand(t *testing.T) {
	command, err := DecodeCommand([]byte(`{"type":"command","command_id":"cmd-1","command":"collect_now","payload":{}}`))
	if err != nil {
		t.Fatalf("DecodeCommand() error = %v", err)
	}
	if command.ID != "cmd-1" || command.Name != "collect_now" {
		t.Fatalf("DecodeCommand() = %+v", command)
	}
}

func TestDecodeCommandRejectsMalformedAndUnsupportedMessages(t *testing.T) {
	tests := []string{
		`{"type":"command","command_id":"x","command":"collect_now","payload":{`,
		`{"type":"telemetry"}`,
		`{"type":"command","command":"collect_now"}`,
		`{"type":"command","command_id":"x"}`,
	}
	for _, input := range tests {
		if _, err := DecodeCommand([]byte(input)); err == nil {
			t.Errorf("DecodeCommand(%s) error = nil, want validation error", input)
		}
	}
}

func TestTelemetryAckMessageCarriesStableMessageID(t *testing.T) {
	at := time.Date(2026, 12, 7, 0, 0, 0, 0, time.FixedZone("test", 3600))
	message := TelemetryAckMessage("agent-1", "message-1", at)
	data, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Message
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Type != TypeTelemetryAck || decoded.AgentID != "agent-1" || decoded.MessageID != "message-1" {
		t.Fatalf("decoded acknowledgement = %+v", decoded)
	}
	if decoded.Status != "accepted" {
		t.Fatalf("ack status = %q, want accepted", decoded.Status)
	}
	if !decoded.Timestamp.Equal(at.UTC()) {
		t.Fatalf("timestamp = %s, want %s", decoded.Timestamp, at.UTC())
	}
}

func TestDecodeTelemetryAckValidatesRequiredFields(t *testing.T) {
	tests := []struct {
		name    string
		json    string
		wantErr string
	}{
		{name: "valid accepted ack", json: `{"type":"telemetry_ack","message_id":"message-1","agent_id":"agent-1","status":"accepted"}`},
		{name: "rejected status", json: `{"type":"telemetry_ack","message_id":"message-1","agent_id":"agent-1","status":"rejected"}`, wantErr: "status"},
		{name: "wrong agent", json: `{"type":"telemetry_ack","message_id":"message-1","agent_id":"other-agent","status":"accepted"}`, wantErr: "agent_id"},
		{name: "unknown message ID is structurally valid", json: `{"type":"telemetry_ack","message_id":"unknown","agent_id":"agent-1","status":"accepted"}`},
		{name: "missing message ID", json: `{"type":"telemetry_ack","agent_id":"agent-1","status":"accepted"}`, wantErr: "message_id"},
		{name: "message ID surrounding whitespace", json: `{"type":"telemetry_ack","message_id":" message-1 ","agent_id":"agent-1","status":"accepted"}`, wantErr: "whitespace"},
		{name: "missing status", json: `{"type":"telemetry_ack","message_id":"message-1","agent_id":"agent-1"}`, wantErr: "status"},
		{name: "missing agent ID", json: `{"type":"telemetry_ack","message_id":"message-1","status":"accepted"}`, wantErr: "agent_id"},
		{name: "wrong type", json: `{"type":"heartbeat","message_id":"message-1","agent_id":"agent-1","status":"accepted"}`, wantErr: "type"},
		{name: "invalid JSON", json: `{"type":"telemetry_ack"`, wantErr: "JSON"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ack, err := DecodeTelemetryAck([]byte(test.json), "agent-1")
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("DecodeTelemetryAck() error = %v, want containing %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("DecodeTelemetryAck() error = %v", err)
			}
			if ack.Type != TypeTelemetryAck || ack.AgentID != "agent-1" || ack.MessageID == "" || ack.Status != "accepted" {
				t.Fatalf("DecodeTelemetryAck() = %+v", ack)
			}
		})
	}
}
