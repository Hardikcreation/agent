package websocket

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"agnigate-thin-client/pkg/telemetry"
)

const (
	TypeTelemetry     = "telemetry"
	TypeHeartbeat     = "heartbeat"
	TypeCommand       = "command"
	TypeCommandResult = "command_result"
	TypeTelemetryAck  = "telemetry_ack"
)

// Message is the JSON envelope exchanged by the agent and test server.
// Fields unused by a particular message type are omitted.
type Message struct {
	Type      string              `json:"type"`
	AgentID   string              `json:"agent_id,omitempty"`
	Timestamp time.Time           `json:"timestamp,omitempty"`
	MessageID string              `json:"message_id,omitempty"`
	Data      *telemetry.Snapshot `json:"data,omitempty"`
	CommandID string              `json:"command_id,omitempty"`
	Command   string              `json:"command,omitempty"`
	Payload   json.RawMessage     `json:"payload,omitempty"`
	Status    string              `json:"status,omitempty"`
	Text      string              `json:"message,omitempty"`
}

// Command is a validated command received from the WebSocket server.
type Command struct {
	ID      string          `json:"command_id"`
	Name    string          `json:"command"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// TelemetryAck is a server confirmation for one accepted telemetry message.
type TelemetryAck struct {
	Type      string
	AgentID   string
	MessageID string
	Status    string
}

// DecodeTelemetryAck validates the acknowledgement envelope and its required fields.
func DecodeTelemetryAck(data []byte, expectedAgentID string) (TelemetryAck, error) {
	var message Message
	if err := json.Unmarshal(data, &message); err != nil {
		return TelemetryAck{}, fmt.Errorf("invalid JSON")
	}
	if message.Type != TypeTelemetryAck {
		return TelemetryAck{}, fmt.Errorf("message type must be %q", TypeTelemetryAck)
	}
	if strings.TrimSpace(message.MessageID) == "" {
		return TelemetryAck{}, fmt.Errorf("message_id is required")
	}
	if strings.TrimSpace(message.MessageID) != message.MessageID {
		return TelemetryAck{}, fmt.Errorf("message_id must not contain surrounding whitespace")
	}
	if strings.TrimSpace(expectedAgentID) == "" || strings.TrimSpace(message.AgentID) == "" {
		return TelemetryAck{}, fmt.Errorf("agent_id is required")
	}
	if message.AgentID != expectedAgentID {
		return TelemetryAck{}, fmt.Errorf("agent_id does not match this agent")
	}
	if message.Status != "accepted" {
		return TelemetryAck{}, fmt.Errorf("status must be %q", "accepted")
	}
	return TelemetryAck{
		Type: message.Type, AgentID: message.AgentID,
		MessageID: message.MessageID, Status: message.Status,
	}, nil
}

// DecodeCommand validates an inbound JSON command envelope.
func DecodeCommand(data []byte) (Command, error) {
	var message Message
	if err := json.Unmarshal(data, &message); err != nil {
		return Command{}, fmt.Errorf("decode server message: %w", err)
	}
	if message.Type != TypeCommand {
		return Command{}, fmt.Errorf("unsupported server message type %q", message.Type)
	}
	if strings.TrimSpace(message.CommandID) == "" {
		return Command{}, fmt.Errorf("command_id must not be empty")
	}
	if strings.TrimSpace(message.Command) == "" {
		return Command{}, fmt.Errorf("command must not be empty")
	}
	if len(message.Payload) > 0 && !json.Valid(message.Payload) {
		return Command{}, fmt.Errorf("command payload must be valid JSON")
	}
	return Command{ID: message.CommandID, Name: message.Command, Payload: message.Payload}, nil
}

// HeartbeatMessage creates an outbound heartbeat envelope.
func HeartbeatMessage(agentID string, timestamp time.Time) Message {
	return Message{Type: TypeHeartbeat, AgentID: agentID, Timestamp: timestamp.UTC()}
}

// TelemetryMessage creates an outbound telemetry envelope.
func TelemetryMessage(agentID string, timestamp time.Time, snapshot telemetry.Snapshot) Message {
	return Message{Type: TypeTelemetry, AgentID: agentID, Timestamp: timestamp.UTC(), Data: &snapshot}
}

// TelemetryMessageWithID creates an outbound telemetry envelope with a stable delivery ID.
func TelemetryMessageWithID(agentID, messageID string, timestamp time.Time, snapshot telemetry.Snapshot) Message {
	message := TelemetryMessage(agentID, timestamp, snapshot)
	message.MessageID = messageID
	return message
}

// TelemetryAckMessage creates an acknowledgement for a received telemetry envelope.
func TelemetryAckMessage(agentID, messageID string, timestamp time.Time) Message {
	return Message{Type: TypeTelemetryAck, AgentID: agentID, MessageID: messageID, Status: "accepted", Timestamp: timestamp.UTC()}
}

// CommandResultMessage creates an acknowledgement for a server command.
func CommandResultMessage(agentID string, commandID, status, message string, timestamp time.Time) Message {
	return Message{Type: TypeCommandResult, AgentID: agentID, CommandID: commandID, Status: status, Text: message, Timestamp: timestamp.UTC()}
}
