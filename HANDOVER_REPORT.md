# AgniGate Thin Client Agent — Handover Report

**Prepared:** 2026-12-11  
**Go version:** go1.27.4 linux/amd64  
**Module:** `agnigate-thin-client`  
**Status:** All 55 tests pass. Linux and Windows binaries build cleanly.

---

## 1. Architecture Overview

The agent is a single self-contained Go binary that:

1. Reads a JSON configuration file and environment variables
2. Collects system telemetry (CPU, RAM, disk, network) on a schedule
3. Enqueues each telemetry snapshot to one or more durable per-destination file queues
4. Delivers from each queue independently over a persistent WebSocket connection
5. Handles server commands (refresh config, collect now, get status)
6. Runs as a Linux systemd service with a dedicated system account

### Component Map

```
cmd/agent/main.go              ← entry point; flag parsing, config load, Run()
internal/agent/agent.go        ← orchestrator; collectors, destinations, schedules
internal/agent/telemetry.go    ← snapshot assembly from collector results
internal/collector/            ← CPU / memory / disk / network / system (each with Source interface)
internal/command/dispatcher.go ← server command validation and dispatch
internal/config/config.go      ← JSON config load, defaults, validation, env-var resolution
internal/logging/logger.go     ← structured slog text logger
internal/scheduler/scheduler.go← run-immediately-then-tick helper
internal/storage/queue.go      ← durable file-backed queue with atomic writes
internal/transport/websocket/  ← reconnecting WS client + message codecs
pkg/telemetry/snapshot.go      ← shared telemetry model (Snapshot, DiskPartition, NetworkInterface)
cmd/test-server/main.go        ← mock NMS WebSocket server for local testing
configs/                       ← configuration templates
deploy/systemd/                ← systemd unit file
scripts/                       ← build, install, uninstall
```

### Data Flow

```
Scheduler (every N seconds)
        │
        ▼
CollectSnapshot()
  system → hostname, OS, arch, CPU count
  cpu    → cpu_usage_percent (250ms blocking sample)
  memory → total/used/available/free bytes, usage %
  disk   → per-partition total/used/free/usage % (pseudo-FSes excluded)
  network→ per-interface counters + calculated byte rates (loopback excluded)
        │
        │  One snapshot, one message_id (16 random bytes, hex)
        │  json.Marshal → payload []byte
        │
  ┌─────▼──────┐    ┌─────────────┐
  │ Destination│    │ Destination │  (1-8 destinations, independent)
  │  local_nms │    │  cloud_nms  │
  │            │    │             │
  │ Queue dir  │    │ Queue dir   │  fsync-safe files: <UnixNano>-<msgID>.json
  │   ↓        │    │   ↓         │
  │ runDelivery│    │ runDelivery │  reads Pending()[0], sends, waits for ACK
  │   ↓        │    │   ↓         │
  │ ws.Client  │    │ ws.Client   │  gorilla/websocket, X-API-Key auth header
  │   ↓        │    │   ↓         │
  │ NMS Server │    │ NMS Server  │
  └────────────┘    └─────────────┘
```

---

## 2. Complete Source File Inventory

| File | Purpose |
|---|---|
| `go.mod` | Module `agnigate-thin-client`, Go 1.22, 2 direct deps |
| `go.sum` | Dependency checksums |
| `cmd/agent/main.go` | Binary entry point |
| `cmd/agent/signals_unix.go` | SIGINT/SIGTERM context (build tag `!windows`) |
| `cmd/agent/signals_windows.go` | os.Interrupt context (build tag `windows`) |
| `cmd/test-server/main.go` | Local mock NMS (loopback WebSocket) |
| `cmd/test-server/main_test.go` | Tests for serverAddress() |
| `cmd/test-server/signals_unix.go` | Signal handling for test server on Unix |
| `cmd/test-server/signals_windows.go` | Signal handling for test server on Windows |
| `pkg/telemetry/snapshot.go` | `Snapshot`, `DiskPartition`, `NetworkInterface` structs |
| `internal/agent/agent.go` | Orchestrator, `destination` struct, delivery loops |
| `internal/agent/agent_test.go` | 6 integration tests with real httptest WS servers |
| `internal/agent/telemetry.go` | `CollectSnapshot()` |
| `internal/agent/telemetry_test.go` | 7 unit tests for ack logic and warning dedup |
| `internal/collector/collector.go` | `Collector` interface, `Result`, `Failure` types |
| `internal/collector/cpu/cpu.go` | 250ms CPU % sample via gopsutil |
| `internal/collector/cpu/cpu_test.go` | 4 tests with fake source |
| `internal/collector/disk/disk.go` | Partition enumeration, pseudo-FS filter |
| `internal/collector/disk/disk_test.go` | 5 tests |
| `internal/collector/memory/memory.go` | Virtual memory via gopsutil |
| `internal/collector/memory/memory_test.go` | 4 tests |
| `internal/collector/network/network.go` | Per-interface counters + rate calculation |
| `internal/collector/network/network_test.go` | 5 tests with fake clock |
| `internal/collector/system/system.go` | Hostname, OS, arch, CPU count |
| `internal/collector/system/system_test.go` | 3 tests |
| `internal/command/dispatcher.go` | Command validation, dedup, execution |
| `internal/command/dispatcher_test.go` | 3 tests |
| `internal/config/config.go` | JSON load, defaults, env overrides, validation |
| `internal/config/config_test.go` | 15 tests |
| `internal/logging/logger.go` | slog text logger |
| `internal/logging/logger_test.go` | 2 tests |
| `internal/scheduler/scheduler.go` | Run-immediately scheduler |
| `internal/scheduler/scheduler_test.go` | 3 tests |
| `internal/storage/queue.go` | Durable file queue, atomic write, ACK removal |
| `internal/storage/queue_test.go` | 6 tests |
| `internal/storage/syncdir_unix.go` | fsync on directory (Unix) |
| `internal/storage/syncdir_windows.go` | No-op fsync (Windows) |
| `internal/transport/websocket/client.go` | Reconnecting WS client, write loop, backoff |
| `internal/transport/websocket/client_test.go` | 7 tests with real httptest WS servers |
| `internal/transport/websocket/messages.go` | Message envelope codecs, ACK/command decoders |
| `internal/transport/websocket/messages_test.go` | 4 tests |
| `configs/agent.json` | Local development single-server config |
| `configs/agent.ubuntu.json` | Production single-server config template |
| `configs/agent.dual-destination.json` | Development dual-destination config (actual IPs) |
| `deploy/systemd/agnigate-agent.service` | Hardened systemd unit |
| `scripts/build-linux-amd64.sh` | Builds `dist/agnigate-agent-linux-amd64` |
| `scripts/install.sh` | Installs binary + service account + config |
| `scripts/uninstall.sh` | Removes binary and service unit |

---

## 3. WebSocket Protocol

### Connection

```
Agent → NMS Server
  GET /ws HTTP/1.1
  Upgrade: websocket
  Connection: Upgrade
  X-API-Key: <api-key>
  Sec-WebSocket-Key: ...
  Sec-WebSocket-Version: 13

NMS Server → Agent
  HTTP/1.1 101 Switching Protocols
```

The API key is sent as a plain HTTP header on the upgrade request. The server must validate it before upgrading. Any non-101 response is treated as a connection failure (401 is logged as `status_code=401`).

### Message Types

| `type` field | Direction | Purpose |
|---|---|---|
| `telemetry` | Agent → NMS | Telemetry snapshot with all metrics |
| `heartbeat` | Agent → NMS | Keep-alive / liveness signal |
| `command_result` | Agent → NMS | Response to a server command |
| `command` | NMS → Agent | Server-issued command |
| `telemetry_ack` | NMS → Agent | Acknowledgement for one telemetry message |

### Shared Envelope

```go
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
```

### Ping / Pong

The agent sends a WebSocket `PING` frame every 25 seconds. The server must respond with `PONG` within 60 seconds or the connection is closed and reconnection begins.

---

## 4. Sample Messages

### Telemetry Message (agent → NMS)

```json
{
  "type": "telemetry",
  "agent_id": "dev-agent-001",
  "timestamp": "2026-12-10T12:48:50.724173629Z",
  "message_id": "de07d195495c960129d3beee2fc9f5fb",
  "data": {
    "device_id": "dev-agent-001",
    "hostname": "agnigatenms",
    "operating_system": "linux",
    "architecture": "amd64",
    "collected_at": "2026-12-10T12:48:50.724173629Z",
    "metrics": {
      "logical_cpu_count": 8,
      "cpu_usage_percent": 0.5,
      "memory_total_bytes": 8054460416,
      "memory_used_bytes": 4239577088,
      "memory_available_bytes": 3070144512,
      "memory_free_bytes": 2345693184,
      "memory_usage_percent": 52.64,
      "disks": [
        {
          "mount_point": "/",
          "filesystem_type": "ext4",
          "total_bytes": 237201645568,
          "used_bytes": 63746916352,
          "free_bytes": 162679193600,
          "usage_percent": 26.87
        }
      ],
      "network_interfaces": [
        {
          "name": "wlp0s20f3",
          "is_up": true,
          "bytes_received": 4670606370,
          "bytes_sent": 536924666,
          "packets_received": 4421343,
          "packets_sent": 1031468,
          "receive_bytes_per_second": 1565.1,
          "transmit_bytes_per_second": 1232.6
        }
      ]
    }
  }
}
```

**Notes:**
- `message_id`: 32-char lowercase hex string (16 crypto-random bytes). Used for idempotent queue storage and ACK matching.
- `receive_bytes_per_second` / `transmit_bytes_per_second`: `null` on first sample; non-null after two consecutive samples for an up interface.
- `disks`: only real, accessible, non-pseudo filesystems. Pseudo types excluded: `proc`, `sysfs`, `tmpfs`, `cgroup`, `squashfs`, `devtmpfs`, and ~15 others.

### Heartbeat Message (agent → NMS)

```json
{
  "type": "heartbeat",
  "agent_id": "dev-agent-001",
  "timestamp": "2026-12-10T12:49:05.000Z"
}
```

### Telemetry ACK (NMS → agent)

```json
{
  "type": "telemetry_ack",
  "agent_id": "dev-agent-001",
  "message_id": "de07d195495c960129d3beee2fc9f5fb",
  "status": "accepted",
  "timestamp": "2026-12-10T12:48:51.000Z"
}
```

**ACK rules (enforced by agent):**
- `type` must be `"telemetry_ack"`
- `agent_id` must exactly match the agent's configured ID
- `message_id` must exactly match the in-flight record (no leading/trailing whitespace)
- `status` must be `"accepted"` — any other value is rejected and the record is kept

### Command (NMS → agent)

```json
{
  "type": "command",
  "command_id": "refresh-cfg-20241210-001",
  "command": "refresh_config",
  "payload": {}
}
```

Supported commands: `refresh_config`, `collect_now`, `get_agent_status`.  
`command_id` pattern: `[A-Za-z0-9._:-]{1,128}`. Duplicate IDs within a session are rejected.

### Command Result (agent → NMS)

```json
{
  "type": "command_result",
  "agent_id": "dev-agent-001",
  "command_id": "refresh-cfg-20241210-001",
  "status": "success",
  "message": "configuration is valid; restart the agent to apply changed settings",
  "timestamp": "2026-12-10T12:49:00.000Z"
}
```

`status` values: `"success"`, `"rejected"`, `"error"`.

---

## 5. Configuration Reference

### Legacy Single-Server Format (fully backward compatible)

```json
{
  "agent_name": "agnigate-thin-client",
  "agent_id": "unique-device-id",
  "server_url": "wss://nms.example.com/ws",
  "telemetry_interval_seconds": 30,
  "heartbeat_interval_seconds": 15,
  "reconnect_initial_seconds": 1,
  "reconnect_maximum_seconds": 30,
  "queue_directory": "/var/lib/agnigate-agent/queue",
  "queue_maximum_bytes": 268435456,
  "queue_maximum_records": 10000,
  "queue_retention_hours": 168,
  "log_level": "info"
}
```

### Dual-Destination Format

```json
{
  "agent_name": "agnigate-thin-client",
  "agent_id": "unique-device-id",
  "telemetry_interval_seconds": 30,
  "heartbeat_interval_seconds": 15,
  "reconnect_initial_seconds": 1,
  "reconnect_maximum_seconds": 30,
  "queue_directory": "/var/lib/agnigate-agent/queue",
  "log_level": "info",
  "destinations": [
    {
      "name": "local_nms",
      "server_url": "wss://192.168.1.100:8443/ws",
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

**Queue isolation:** With two destinations, queues are automatically placed in `<queue_directory>/local_nms/` and `<queue_directory>/cloud_nms/`. With one destination, the base `queue_directory` is used directly (preserving existing queued records on upgrade).

### Configuration Defaults

| Field | Default |
|---|---|
| `telemetry_interval_seconds` | 30 |
| `heartbeat_interval_seconds` | 15 |
| `reconnect_initial_seconds` | 1 |
| `reconnect_maximum_seconds` | 30 |
| `queue_directory` | `./data/queue` |
| `queue_maximum_bytes` | 268435456 (256 MiB) |
| `queue_maximum_records` | 10000 |
| `queue_retention_hours` | 168 (7 days) |
| `server_url` | `ws://localhost:8080/ws` |
| `log_level` | (required, no default) |

**URL rules:**
- `ws://` only for `localhost` / loopback, unless `"allow_insecure_ws": true` is set on the destination (development only)
- `wss://` required for all remote production servers
- No embedded credentials in URLs

### Per-Destination Optional Overrides

Each destination entry in the array can include any subset of:
`queue_directory`, `queue_maximum_bytes`, `queue_maximum_records`, `queue_retention_hours`, `reconnect_initial_seconds`, `reconnect_maximum_seconds`, `allow_insecure_ws`.  
Omitted fields inherit from the top-level config.

---

## 6. Environment Variables

| Variable | Purpose |
|---|---|
| `AGNI_GATE_API_KEY` | API key for all destinations (or single-server mode) |
| `AGNI_GATE_API_KEY_<DEST>` | Per-destination key, overrides global key |

**Key resolution order (highest wins):**
1. `AGNI_GATE_API_KEY_<DEST>` (e.g., `AGNI_GATE_API_KEY_LOCAL_NMS`)
2. `AGNI_GATE_API_KEY`
3. `api_key` in the destination JSON block
4. Top-level `api_key` in the JSON file

**Destination env var naming rule:**  
Destination name → uppercase letters, non-alphanumeric → `_`.  
Examples: `local_nms` → `AGNI_GATE_API_KEY_LOCAL_NMS`, `cloud-nms` → `AGNI_GATE_API_KEY_CLOUD_NMS`

**On Linux systemd install**, API keys go in `/etc/agnigate-agent/agent.env` (mode 0640, root:agnigate-agent), not in the JSON config file.

---

## 7. Queue Implementation

Each record is a separate JSON file on disk:

**Filename:** `<UnixNano padded to 20 digits>-<message_id>.json`  
**Example:** `01796893467720496867-ef4cd7eb76fa85b9a6b05f838f5c53ff.json`

**Record file contents:**
```json
{
  "id": "ef4cd7eb76fa85b9a6b05f838f5c53ff",
  "created_at": "2026-12-10T09:04:27.72Z",
  "payload": "<base64-encoded JSON of the full telemetry WS message>"
}
```

**Write path:** `CreateTemp` (`.pending-*.tmp`) → `Chmod(0600)` → `Write` → `Sync` → `Close` → `Rename` → `fsyncDirectory`. Atomic on Linux; best-effort on Windows.

**Pending():** Reads all `*.json` files, sorts by `(created_at, id)`. Delivery always starts from the oldest.

**Acknowledge():** Locates file by scanning for suffix `-<id>.json`, removes it, fsyncs directory.

**Retention:** Records older than `queue_retention_hours` are pruned on every Open/Enqueue/Pending/Stats call.

**Capacity:** Rejects new records when `count+1 > MaximumRecords` or `size+len(newRecord) > MaximumBytes`. Never drops existing unacknowledged records.

---

## 8. Delivery and Retry

Each destination has an independent delivery loop (`runDelivery`):

```
1. Wait for connection, wake signal, ticker (250ms), or ACK
2. If not connected → clear in-flight state, loop
3. If in-flight message and within retry window → loop
4. If in-flight message past retry window → log timeout, retry
5. Read Pending()[0] from queue
6. client.Send(message) → non-blocking push to 64-slot outgoing channel
7. Set inFlight = record.ID; retryAt = now + backoff; backoff *= 2
8. On ACK received:
   - Validate (type, agent_id, message_id, status == "accepted")
   - queue.Acknowledge(id) → delete file
   - Reset backoff to initial; clear inFlight; wake delivery
9. On connection reset (Connections() signal) → clear inFlight (server may not have seen the message)
```

**Backoff:** `initialSeconds` → `2×` per retry → `maximumSeconds` cap. Jitter ±20% applied to reconnection delays. Default: 1s → 2s → 4s → 8s → 16s → 30s.

**Queue-full handling:** If the in-process WebSocket outgoing channel (cap 64) is full (`ErrQueueFull`), delivery backs off without logging. `ErrNotConnected` skips silently.

---

## 9. Test Suite Results

**Test run (go1.27.4, 2026-12-11):** 55 tests, 13 packages, all PASS.

```
cmd/test-server           2 tests  PASS  (serverAddress)
internal/agent           13 tests  PASS  (integration: telemetry + commands + dual-destination)
internal/collector/cpu    4 tests  PASS
internal/collector/disk   5 tests  PASS
internal/collector/memory 4 tests  PASS
internal/collector/network 5 tests PASS
internal/collector/system  3 tests PASS
internal/command           3 tests PASS
internal/config           15 tests PASS
internal/logging           2 tests PASS
internal/scheduler         3 tests PASS
internal/storage           6 tests PASS
internal/transport/websocket 11 tests PASS
```

All agent integration tests use real in-process `httptest.Server` WebSocket servers — no external dependencies required.

---

## 10. Build Instructions

### Prerequisites

- Go 1.22 or later (tested on 1.27.4)
- No CGO required (`CGO_ENABLED=0` for all builds)
- Linux cross-compilation to Windows requires no additional tooling

### Linux AMD64 (via script)

```bash
cd agnigate-thin-client
./scripts/build-linux-amd64.sh
# Output: dist/agnigate-agent-linux-amd64
```

### Linux AMD64 (manual)

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
  go build -trimpath -buildvcs=false -ldflags='-s -w' \
  -o dist/agnigate-agent-linux-amd64 ./cmd/agent
```

### Windows AMD64 (cross-compile from Linux)

```bash
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 \
  go build -trimpath -buildvcs=false -ldflags='-s -w' \
  -o dist/agnigate-agent-windows-amd64.exe ./cmd/agent
```

### Linux ARM64 (Raspberry Pi, AWS Graviton)

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
  go build -trimpath -buildvcs=false -ldflags='-s -w' \
  -o dist/agnigate-agent-linux-arm64 ./cmd/agent
```

### Mock Test Server (Linux only, loopback)

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
  go build -trimpath -o dist/agnigate-test-server-linux-amd64 ./cmd/test-server
```

### Run Tests

```bash
go test ./...                              # all packages
go test -race ./internal/agent ./internal/storage  # race detector (key packages)
go test -v ./internal/config               # verbose single package
```

### Note on Binary Name Discrepancy

The build script (`scripts/build-linux-amd64.sh`) produces `dist/agnigate-agent-linux-amd64`. The existing file `dist/agnigate-thin-client-linux-amd64` was produced by a manual build during development. The install script references `dist/agnigate-agent-linux-amd64`. Use the script output for installation.

---

## 11. Linux Service Installation

```bash
# 1. Build the binary
./scripts/build-linux-amd64.sh

# 2. Install (creates user, copies files, installs systemd unit)
sudo ./scripts/install.sh

# 3. Configure
sudo nano /etc/agnigate-agent/agent.json         # set agent_id and server_url
echo "AGNI_GATE_API_KEY=your-secret" | sudo tee /etc/agnigate-agent/agent.env
sudo chmod 640 /etc/agnigate-agent/agent.env
sudo chown root:agnigate-agent /etc/agnigate-agent/agent.env

# 4. Start
sudo systemctl enable --now agnigate-agent

# 5. Check
sudo systemctl status agnigate-agent
sudo journalctl -u agnigate-agent -f
```

**Installed paths:**
- Binary: `/opt/agnigate-agent/agnigate-agent`
- Config: `/etc/agnigate-agent/agent.json` (mode 0640)
- Secrets: `/etc/agnigate-agent/agent.env` (mode 0640)
- Queue: `/var/lib/agnigate-agent/queue/` (mode 0700, owned by agnigate-agent)
- Service unit: `/etc/systemd/system/agnigate-agent.service`

**Systemd hardening:** `NoNewPrivileges=true`, `PrivateTmp=true`, `ProtectSystem=strict`, `ProtectHome=true`, `UMask=0077`.

---

## 12. Running the Mock Server (for NMS integration development)

The mock server implements the full agent-side WebSocket protocol: it authenticates via `X-API-Key`, upgrades the connection, sends a `refresh_config` command on connect, acknowledges every telemetry message, and logs all received messages.

```bash
# Start mock server on port 8080 (loopback only)
AGNI_GATE_API_KEY=test-secret \
  go run ./cmd/test-server

# Custom port
AGNI_GATE_TEST_SERVER_PORT=9090 AGNI_GATE_API_KEY=test-secret \
  go run ./cmd/test-server

# Run agent against it (separate terminal)
AGNI_GATE_API_KEY=test-secret \
  go run ./cmd/agent -config configs/agent.json
```

---

## 13. What is Implemented

| Feature | Status |
|---|---|
| CPU usage collection (per-host %, 250ms sample) | ✅ |
| Memory collection (total/used/free/available, %) | ✅ |
| Disk collection (per-partition, pseudo-FS excluded) | ✅ |
| Network collection (per-interface counters + byte rates) | ✅ |
| System identity (hostname, OS, arch, CPU count) | ✅ |
| WebSocket transport with X-API-Key authentication | ✅ |
| Persistent durable queue (atomic fsync file writes) | ✅ |
| Reconnection with exponential backoff + jitter | ✅ |
| ACK-based delivery guarantee | ✅ |
| Telemetry retention and auto-expiry | ✅ |
| Queue size and record count limits | ✅ |
| Dual-destination (independent connections, queues, retries) | ✅ |
| Up to 8 configurable destinations | ✅ |
| Per-destination API keys via environment variables | ✅ |
| Legacy single-server config (backward compatible) | ✅ |
| `allow_insecure_ws` flag for dev environments | ✅ |
| Server commands: `refresh_config`, `collect_now`, `get_agent_status` | ✅ |
| Command deduplication across both NMS servers | ✅ |
| Structured logging (slog) with destination labels | ✅ |
| Linux systemd service with hardened unit | ✅ |
| Linux cross-compile to Windows | ✅ |
| Linux ARM64 cross-compile | ✅ (not yet tested) |
| `go fmt` / `go vet` clean | ✅ |
| Full unit + integration test suite | ✅ |

---

## 14. What is NOT Implemented (NMS integration gaps)

| Feature | Notes |
|---|---|
| **Windows background service** | Binary runs as a console process on Windows. `cmd/agent/signals_windows.go` handles Ctrl+C. No Windows Service (`kardianos/service`) integration yet. |
| **Windows system tray GUI** | No systray application. No `fyne`, `systray`, or equivalent dependency. |
| **NMS WebSocket receiver** | The AgniGate NMS backend has no endpoint that accepts this protocol. The backend is FastAPI/Python and handles SNMP/SSH monitoring. A new WebSocket route is needed. |
| **TLS client certificates** | Only API key auth. No mTLS support. |
| **Compression** | Payloads are uncompressed JSON. |
| **Process metrics** | No per-process CPU/RAM collection. |
| **GPU metrics** | Not collected. |
| **Custom metric plugins** | No plugin API. |
| **Dynamic destination management** | Adding/removing destinations requires restart. |
| **HTTP health endpoint** | No `/health` or `/metrics` HTTP endpoint. |
| **Prometheus export** | No metrics exposition. |
| **Log file output** | Logs go to stdout only. Journald captures via systemd. |

---

## 15. Known Issues

| Issue | Impact | Notes |
|---|---|---|
| Binary name inconsistency | Minor | `scripts/build-linux-amd64.sh` outputs `agnigate-agent-linux-amd64`; a manual build previously created `agnigate-thin-client-linux-amd64` in `dist/`. The install script uses the script name. |
| `data/queue/` committed to repo | Minor | 80 real telemetry queue files from development runs are present in `data/queue/`. They should be in `.gitignore` and cleaned before transfer. |
| `internal/service/` directory is empty | Cosmetic | Was likely a placeholder for a Windows Service integration that was never written. |
| `allow_insecure_ws: true` in dual-destination config | Dev only | `configs/agent.dual-destination.json` has this flag set for the two dev IPs. Must be removed for production config. |
| Cloud NMS (189.31.38.191:3004) authentication mismatch | Blocker | nginx requires HTTP Basic Auth; agent sends `X-API-Key`. No WebSocket receiver endpoint exists. |
| Local NMS (192.168.100.40:8443) unreachable | Blocker | Port refused — service not running. |
| `anaconda_projects/` directory present | Noise | Unrelated Anaconda project directory present in the repo root. Should be removed before packaging. |

---

## 16. NMS Integration Requirements

To receive telemetry from this agent, the NMS backend needs to implement:

### Minimum WebSocket Receiver

```
Endpoint:  /ws  (or any path, configured in agent's server_url)
Protocol:  WebSocket (RFC 6455)
Auth:      HTTP header X-API-Key: <secret> on the upgrade request
           → respond 401 if invalid, 101 Switching Protocols if valid
```

**On connect:**
- Optionally send one or more `{"type":"command","command_id":"...","command":"refresh_config","payload":{}}` messages

**On receive:**
- Parse JSON envelope, check `type` field
- For `type == "telemetry"`: store data, then send:
  ```json
  {
    "type": "telemetry_ack",
    "agent_id": "<same agent_id from message>",
    "message_id": "<same message_id from message>",
    "status": "accepted",
    "timestamp": "<current UTC time>"
  }
  ```
- For `type == "heartbeat"`: update last-seen timestamp, no reply needed
- For `type == "command_result"`: update command execution record

**Keep-alive:** Respond to WebSocket `PING` frames with `PONG` frames. The agent sends pings every 25 seconds and disconnects if no pong within 60 seconds.

### FastAPI Example (Python)

```python
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Header, HTTPException
import json, datetime

router = APIRouter()

@router.websocket("/ws")
async def agent_websocket(websocket: WebSocket, x_api_key: str = Header(None)):
    if x_api_key != EXPECTED_API_KEY:
        await websocket.close(code=4001)
        return
    await websocket.accept()
    try:
        while True:
            data = await websocket.receive_text()
            msg = json.loads(data)
            if msg["type"] == "telemetry":
                # store msg["data"] in database
                await websocket.send_text(json.dumps({
                    "type": "telemetry_ack",
                    "agent_id": msg["agent_id"],
                    "message_id": msg["message_id"],
                    "status": "accepted",
                    "timestamp": datetime.datetime.utcnow().isoformat() + "Z"
                }))
            elif msg["type"] == "heartbeat":
                pass  # update last-seen
    except WebSocketDisconnect:
        pass
```

**Note:** FastAPI's WebSocket does not automatically handle HTTP header authentication before the upgrade in the same way as plain HTTP routes. The `Header` parameter approach above works with some configurations; alternatively, validate a query parameter or use a middleware. Test carefully.

---

## 17. Transfer Package Commands

The following commands prepare a clean transfer archive. Run them from the development machine.

```bash
cd /home/agnigate/Desktop/agent

# Step 1: Clean development artifacts
cd agnigate-thin-client
rm -rf data/queue/           # remove queued telemetry (not source code)
rm -rf dist/                 # remove compiled binaries
rm -rf anaconda_projects/    # remove unrelated directory
rm -f DEPLOYMENT_STATUS.md DEVELOPMENT_SETUP.md QUICK_START.md
rm -f CHANGES_SUMMARY.txt

# Step 2: Sanitize the dual-destination config (remove real IPs and dev flags)
# Edit configs/agent.dual-destination.json to use placeholder URLs before packaging

# Step 3: Verify tests still pass on clean state
go test ./...

# Step 4: Create the transfer archive
cd ..
tar -czf agnigate-thin-client-handover-$(date +%Y%m%d).tar.gz \
  --exclude='agnigate-thin-client/.git' \
  --exclude='agnigate-thin-client/data' \
  --exclude='agnigate-thin-client/dist' \
  --exclude='agnigate-thin-client/anaconda_projects' \
  agnigate-thin-client/

# Step 5: Verify archive contents
tar -tzf agnigate-thin-client-handover-$(date +%Y%m%d).tar.gz | head -60

# Step 6: Verify archive size (should be ~200-400 KB without binaries/data)
ls -lh agnigate-thin-client-handover-*.tar.gz
```

### On the Receiving System

```bash
# Prerequisite: Go 1.22 or later
go version

# Extract
tar -xzf agnigate-thin-client-handover-20261211.tar.gz
cd agnigate-thin-client

# Download dependencies
go mod download

# Verify tests pass
go test ./...

# Build Linux binary
./scripts/build-linux-amd64.sh

# Build Windows binary
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 \
  go build -trimpath -buildvcs=false -ldflags='-s -w' \
  -o dist/agnigate-agent-windows-amd64.exe ./cmd/agent

# Run with mock server to verify end-to-end
# Terminal 1:
AGNI_GATE_API_KEY=test go run ./cmd/test-server

# Terminal 2:
AGNI_GATE_API_KEY=test go run ./cmd/agent -config configs/agent.json
```

---

## 18. Dependencies

```
github.com/gorilla/websocket v1.5.3   — WebSocket client/server
github.com/shirou/gopsutil/v4 v4.25.2 — CPU, memory, disk, network collection
```

**Transitive (all indirect):**
```
github.com/ebitengine/purego   v0.8.2    (gopsutil → macOS)
github.com/go-ole/go-ole      v1.2.6    (gopsutil → Windows WMI)
github.com/lufia/plan9stats    v0.0.0    (gopsutil → Plan 9)
github.com/power-devops/perfstat v0.0.0  (gopsutil → AIX)
github.com/tklauser/go-sysconf v0.3.12  (gopsutil → Linux)
github.com/tklauser/numcpus    v0.6.1   (gopsutil)
github.com/yusufpapurcu/wmi   v1.2.4    (gopsutil → Windows)
golang.org/x/sys              v0.28.0   (gopsutil)
```

No dependency requires CGO. All cross-compilation targets work with `CGO_ENABLED=0`.

---

## 19. What Each Platform Produces

| Target | Binary | Service type | Tray app |
|---|---|---|---|
| Linux AMD64 | `agnigate-agent-linux-amd64` | ✅ systemd (fully implemented) | ❌ |
| Linux ARM64 | `agnigate-agent-linux-arm64` | ✅ same systemd unit | ❌ |
| Windows AMD64 | `agnigate-agent-windows-amd64.exe` | ❌ console only | ❌ |
| macOS ARM64 | cross-compile possible | ❌ no launchd plist | ❌ |

---

## 20. Checklist for Receiving Developer

- [ ] Go 1.22+ installed
- [ ] `go test ./...` passes (all 55 tests)
- [ ] Linux binary builds: `./scripts/build-linux-amd64.sh`
- [ ] Windows binary builds: `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -o dist/AgniGateAgent.exe ./cmd/agent`
- [ ] Read `DUAL_DESTINATION_GUIDE.md` for multi-destination config
- [ ] Read `IMPLEMENTATION_REPORT.md` for architecture details
- [ ] Add `/ws` WebSocket route to NMS backend (FastAPI example in section 16)
- [ ] Configure `X-API-Key` validation in NMS backend
- [ ] Choose API keys and set `AGNI_GATE_API_KEY` environment variable on agent machines
- [ ] For Windows Service: add `github.com/kardianos/service` dependency and implement service wrapper
- [ ] Remove `allow_insecure_ws: true` from production configs
- [ ] Do not expose the `configs/agent.dual-destination.json` real IP addresses in public repos
