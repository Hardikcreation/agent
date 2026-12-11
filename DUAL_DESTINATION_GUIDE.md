# Dual-Destination Telemetry Delivery Guide

## Overview

The AgniGate Thin Client Agent now supports sending telemetry independently to two or more NMS servers:
- **Local NMS:** Deployed on customer infrastructure
- **Cloud NMS:** Deployed on public cloud

Both destinations receive identical telemetry, with independent:
- WebSocket connections
- Persistent queues
- Retry/reconnection logic
- Acknowledgement handling

## Configuration

### Dual-Destination Configuration

Create a configuration file with the `destinations` array:

```json
{
  "agent_name": "agnigate-thin-client",
  "agent_id": "unique-agent-id",
  "telemetry_interval_seconds": 30,
  "heartbeat_interval_seconds": 15,
  "reconnect_initial_seconds": 1,
  "reconnect_maximum_seconds": 30,
  "log_level": "info",
  "destinations": [
    {
      "name": "local_nms",
      "server_url": "wss://10.0.0.100:8443/ws",
      "enabled": true
    },
    {
      "name": "cloud_nms",
      "server_url": "wss://cloud.example.com/ws",
      "enabled": true
    }
  ]
}
```

### Authentication

API keys are configured via environment variables:

```bash
# Global API key (applies to all destinations if no specific key is set)
export AGNI_GATE_API_KEY=global-secret

# Per-destination API keys (take precedence over global)
export AGNI_GATE_API_KEY_LOCAL_NMS=local-secret
export AGNI_GATE_API_KEY_CLOUD_NMS=cloud-secret
```

**Environment variable naming:** destination name `local_nms` → `AGNI_GATE_API_KEY_LOCAL_NMS`
(lowercase letters/digits → uppercase, hyphens/underscores → underscores)

### Queue Isolation

**Single destination:** Uses the configured queue directory directly.

**Multiple destinations:** Each destination gets its own subdirectory:
- `local_nms` → `./data/queue/local_nms/`
- `cloud_nms` → `./data/queue/cloud_nms/`

This ensures:
- An acknowledgement from Local NMS does not remove records from Cloud NMS queue
- Local NMS failure does not block Cloud NMS delivery
- Independent retry and reconnection per destination

### Per-Destination Settings

Each destination supports independent configuration:

```json
{
  "name": "local_nms",
  "server_url": "wss://10.0.0.100:8443/ws",
  "enabled": true,
  "queue_directory": "/var/lib/agnigate-agent/queue/local",
  "queue_maximum_bytes": 268435456,
  "queue_maximum_records": 10000,
  "queue_retention_hours": 168,
  "reconnect_initial_seconds": 1,
  "reconnect_maximum_seconds": 30
}
```

**Defaults:** If per-destination settings are omitted, they inherit from the top-level configuration.

### Enabling/Disabling Destinations

```json
{
  "destinations": [
    {
      "name": "local_nms",
      "server_url": "wss://10.0.0.100:8443/ws",
      "enabled": true
    },
    {
      "name": "cloud_nms",
      "server_url": "wss://cloud.example.com/ws",
      "enabled": false
    }
  ]
}
```

Disabled destinations are not started and do not consume resources.

## Backward Compatibility

Existing single-server configurations continue to work without modification:

```json
{
  "agent_name": "agnigate-thin-client",
  "agent_id": "unique-agent-id",
  "server_url": "ws://localhost:8080/ws",
  "telemetry_interval_seconds": 30,
  "log_level": "info"
}
```

The agent automatically derives a single destination named `default` from the legacy fields.

## Telemetry Collection

Telemetry is collected **once per interval**, then distributed to all destinations:

1. CPU, memory, disk, network collectors run once
2. A single telemetry message is created with a unique message ID
3. The same payload is enqueued in each destination's persistent queue
4. Each destination sends independently with its own retry/backoff

## Delivery Status

The `get_agent_status` command returns per-destination status:

```text
local_nms: connected=true, last_delivery=success, pending_records=0;
cloud_nms: connected=false, last_delivery=failed, pending_records=12
```

Logs include the destination name:

```text
time=2024-12-10T10:30:00Z level=INFO msg="websocket connected" destination=local_nms
time=2024-12-10T10:30:05Z level=INFO msg="telemetry delivered" destination=local_nms message_id=abc123
time=2024-12-10T10:30:10Z level=WARN msg="websocket connection failed" destination=cloud_nms status_code=503
```

## Independent Failure Handling

### Scenario: Local NMS Unavailable

1. Cloud NMS continues to receive telemetry normally
2. Local NMS telemetry accumulates in its persistent queue
3. Local NMS connection retries with exponential backoff (1s → 2s → 4s → ... → 30s)
4. When Local NMS recovers, queued telemetry is delivered in order

### Scenario: Cloud NMS Connection Drops Mid-Flight

1. Local NMS delivery continues unaffected
2. Cloud NMS telemetry remains in queue until acknowledged
3. Cloud NMS reconnects and retries delivery
4. The agent never removes a queued message until that specific destination acknowledges it

## Commands from Multiple NMS Servers

If both NMS servers send commands:
- Commands are forwarded to a shared dispatcher
- Duplicate command IDs are automatically rejected
- Command results are sent to all connected destinations

Example: Both NMS servers issue `collect_now` with the same ID → executed once, result sent to both.

## Running the Agent

### Build

```bash
./scripts/build-linux-amd64.sh
```

### Run with Dual-Destination Configuration

```bash
export AGNI_GATE_API_KEY_LOCAL_NMS=local-secret
export AGNI_GATE_API_KEY_CLOUD_NMS=cloud-secret

./dist/agnigate-thin-client-linux-amd64 -config configs/agent.dual-destination.json
```

### Systemd Service

Update the service file to include environment variables:

```ini
[Service]
Environment="AGNI_GATE_API_KEY_LOCAL_NMS=local-secret"
Environment="AGNI_GATE_API_KEY_CLOUD_NMS=cloud-secret"
ExecStart=/usr/local/bin/agnigate-thin-client -config /etc/agnigate-agent/agent.json
```

## Testing

### Unit Tests

```bash
go test ./...
```

### Integration Test with Mock Servers

```bash
# Terminal 1: Start local mock NMS
AGNI_GATE_API_KEY=local-secret AGNI_GATE_TEST_SERVER_PORT=8080 go run cmd/test-server/main.go

# Terminal 2: Start cloud mock NMS
AGNI_GATE_API_KEY=cloud-secret AGNI_GATE_TEST_SERVER_PORT=8081 go run cmd/test-server/main.go

# Terminal 3: Run agent with dual-destination config pointing to both servers
export AGNI_GATE_API_KEY_LOCAL_NMS=local-secret
export AGNI_GATE_API_KEY_CLOUD_NMS=cloud-secret
./dist/agnigate-thin-client-linux-amd64 -config configs/agent.dual-destination.json
```

Both mock servers will log received telemetry and heartbeats.

## Validation Checklist

- [ ] Both destinations connect successfully
- [ ] Both destinations receive identical telemetry
- [ ] Stopping one NMS server does not affect the other
- [ ] Telemetry queues independently for unavailable destinations
- [ ] After restart, pending records are delivered
- [ ] API keys are not logged
- [ ] Queue directories are isolated (check filesystem)
- [ ] Acknowledgements from one destination do not affect the other's queue

## Limitations

1. **Maximum destinations:** 8 (configurable limit)
2. **NMS backend compatibility:** This implementation assumes the NMS WebSocket servers support the same telemetry message format and acknowledgement protocol
3. **Message ID reuse:** The same message ID is sent to all destinations; NMS servers must deduplicate if they share a backend
4. **Destination names:** Must be lowercase alphanumeric with hyphens/underscores, start with a letter

## Troubleshooting

### Both destinations fail to connect

```text
level=ERROR msg="telemetry storage problem" destination=local_nms operation="store telemetry"
level=ERROR msg="telemetry storage problem" destination=cloud_nms operation="store telemetry"
```

**Cause:** API keys are missing or invalid.

**Solution:** Set environment variables correctly:

```bash
export AGNI_GATE_API_KEY_LOCAL_NMS=your-local-key
export AGNI_GATE_API_KEY_CLOUD_NMS=your-cloud-key
```

### One destination queue grows unbounded

```text
level=INFO msg="telemetry queued" destination=cloud_nms queue_records=5000 queue_bytes=50000000
```

**Cause:** Destination server is unreachable or rejecting connections.

**Solution:**
1. Check network connectivity to the NMS server
2. Verify the server URL and port
3. Check server logs for authentication/authorization errors
4. If the destination will be offline long-term, disable it in configuration

### "Queue capacity reached" errors

```text
level=ERROR msg="telemetry storage problem" destination=local_nms error="queue capacity reached"
```

**Cause:** Queue limits exceeded.

**Solution:** Increase per-destination limits or reduce retention:

```json
{
  "queue_maximum_bytes": 536870912,
  "queue_maximum_records": 20000,
  "queue_retention_hours": 72
}
```

## Migration from Single-Server Configuration

**No migration needed.** Existing configurations are backward compatible.

To add a second destination:

1. Add the `destinations` array to your configuration
2. Set per-destination API keys as environment variables
3. Restart the agent

**Before:**

```json
{
  "agent_id": "agent-1",
  "server_url": "ws://localhost:8080/ws",
  "queue_directory": "/var/lib/agnigate-agent/queue"
}
```

**After:**

```json
{
  "agent_id": "agent-1",
  "queue_directory": "/var/lib/agnigate-agent/queue",
  "destinations": [
    {
      "name": "primary",
      "server_url": "ws://localhost:8080/ws"
    },
    {
      "name": "secondary",
      "server_url": "wss://backup.example.com/ws"
    }
  ]
}
```

**Queue preservation:** The first destination automatically uses the existing queue directory, so pending records are delivered after restart.

## Architecture Summary

```
Collector Pipeline (runs once per interval)
    ↓
Telemetry Message (single message ID, single payload)
    ↓
  Fan-out
  /     \
Local    Cloud
Queue    Queue
  ↓        ↓
Local    Cloud
WS       WS
Client   Client
  ↓        ↓
Local    Cloud
NMS      NMS
```

Each destination operates independently with its own:
- Persistent file-backed queue
- WebSocket client with reconnection
- Acknowledgement handler
- Delivery retry with exponential backoff

This architecture ensures that a failure in one destination never blocks or affects delivery to another.
