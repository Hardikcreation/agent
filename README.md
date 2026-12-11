# AgniGate Thin Client Agent

A small Go endpoint agent with system and resource telemetry over an outbound
WebSocket connection. The bundled test server binds only to IPv4 loopback.

## Requirements

- Go 1.22 or later
- A local WebSocket test server and agent API key
- The gopsutil system metrics library (downloaded by Go modules)

The Ubuntu target needs no Go installation; deployment uses a standalone Linux
amd64 binary.

## Configuration

Edit `configs/agent.json` for the agent ID, WebSocket URL, collection intervals,
reconnection delays, and log level. The old `monitoring_interval_seconds`
setting remains accepted as an alias for `telemetry_interval_seconds`.

The API key is read from `AGNI_GATE_API_KEY`. Deployment stores it separately
in `/etc/agnigate-agent/agent.env`; the environment variable takes precedence
if a key is also set in JSON. Never commit credentials.

The default URL is `ws://localhost:8080/ws`. Unencrypted `ws://` URLs are
accepted only for localhost or loopback addresses. Remote deployments must use
`wss://`.

## Run locally

In terminal 1, set a throwaway local key and start the test server:

```sh
cd /home/agnigate/Desktop/agent/agnigate-thin-client
AGNI_GATE_API_KEY=local-test-key GOCACHE=/tmp/agnigate-go-build go run -buildvcs=false ./cmd/test-server
```

In terminal 2, use the same key and start the agent:

```sh
cd /home/agnigate/Desktop/agent/agnigate-thin-client
AGNI_GATE_API_KEY=local-test-key GOCACHE=/tmp/agnigate-go-build go run -buildvcs=false ./cmd/agent -config configs/agent.json
```

The server sends a harmless `refresh_config` test command after connection. It
prints telemetry, heartbeats, and command acknowledgements. Press Ctrl+C to
stop either process. On Unix, SIGTERM also triggers graceful cancellation.
If port 8080 is already occupied, set `AGNI_GATE_TEST_SERVER_PORT` in both the
server and agent config (`server_url`) to use another loopback port.

## Protocol and implementation notes

- The agent authenticates the WebSocket upgrade with `X-API-Key`.
- A single writer goroutine serializes application messages and ping frames for
  each connection; the inbound reader validates commands and uses bounded
  queues.
- Failed connections retry with exponential delay, capped by configuration,
  with random jitter. A successful connection resets the delay.
- Telemetry and heartbeat schedules have separate configurable intervals.
  Telemetry is collected on schedule while disconnected and queued before
  delivery. It is also collected on connection and for `collect_now` commands.
- Each telemetry envelope has a stable `message_id`. The receiving server must
  respond with `{"type":"telemetry_ack","agent_id":"…","message_id":"…","status":"accepted"}`
  after accepting that message. A record is removed only after its matching
  acknowledgement. Retries reuse the ID, so production servers should handle
  duplicate IDs idempotently. The local test server implements this protocol;
  production servers must add and verify it before using persistent delivery.
- The queue uses private JSON record files under `queue_directory`, defaults to
  256 MiB / 10,000 records and 7-day retention, and preserves timestamp order.
  When full, it keeps pending records and rejects new records rather than
  dropping unacknowledged telemetry.
- Only `refresh_config`, `collect_now`, and `get_agent_status` are supported.
  The refresh command validates the configuration and reports that a restart
  is needed to apply changed settings.
- Telemetry includes hostname, OS, architecture, and logical CPU count;
  `cpu_usage_percent` is a sampled percentage (0–100) using a context-aware
  250 ms sample window. The first CPU measurement is valid and takes about a
  quarter-second.
- Memory quantities use bytes. `memory_usage_percent` is the used-to-total
  ratio in the range 0–100.
- `disks` contains accessible mounted filesystems with mount point, filesystem
  type when reported by the OS, capacity/used/free bytes, and usage percentage.
  Known pseudo and read-only image filesystems such as proc, sysfs, tmpfs,
  cgroup, debugfs, squashfs, and iso9660 are skipped; ordinary, removable,
  network, and overlay mounts are retained when accessible. Inaccessible
  mounts are skipped while other mounts are retained.
- `network_interfaces` contains cumulative byte/packet counters and byte rates.
  Loopback interfaces are excluded. Rates are bytes per second calculated from
  actual elapsed time; they are JSON `null` until a second valid sample, on a
  counter reset, and while an interface is down. Removed interfaces are removed
  from the sampling baseline.
- There is no gateway routing, MQTT, mTLS, shell command, or destructive
  command support. A failed resource
  collector is logged by collector name and does not discard other valid
  resource results. System identity remains required to send a snapshot.

## Ubuntu deployment

Build the standalone Linux amd64 binary on a machine with Go:

```sh
./scripts/build-linux-amd64.sh
```

Copy the deployment files and `dist/agnigate-agent-linux-amd64` to the Ubuntu
host, then install them. The installer does not enable or start the service:

```sh
sudo ./scripts/install.sh
sudoedit /etc/agnigate-agent/agent.json
sudoedit /etc/agnigate-agent/agent.env
sudo systemctl enable --now agnigate-agent
```

Set `AGNI_GATE_API_KEY=...` in `agent.env`, a unique `agent_id`, and the
production `wss://` endpoint in `agent.json`. Keep the env file owned by
`root:agnigate-agent` with mode `0640`. The service runs under a dedicated
account, writes only to its state directory, restarts after unexpected exits,
and receives SIGTERM for graceful shutdown. Logs go to the system journal.

```sh
sudo systemctl start agnigate-agent
sudo systemctl stop agnigate-agent
sudo systemctl restart agnigate-agent
sudo systemctl status agnigate-agent
sudo systemctl enable agnigate-agent
sudo journalctl -u agnigate-agent -f
```

Uninstalling removes the service unit and binary after a confirmation prompt;
configuration, credentials, account, and queued telemetry remain:

```sh
sudo ./scripts/uninstall.sh
```

## Verify

```sh
GOCACHE=/tmp/agnigate-go-build go test ./...
GOCACHE=/tmp/agnigate-go-build go vet ./...
GOCACHE=/tmp/agnigate-go-build go build -buildvcs=false -o /tmp/agnigate-agent ./cmd/agent
GOCACHE=/tmp/agnigate-go-build go build -buildvcs=false -o /tmp/agnigate-test-server ./cmd/test-server
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOCACHE=/tmp/agnigate-go-build go build -buildvcs=false -o /tmp/agnigate-agent-linux-amd64 ./cmd/agent
```

Cross-builds are useful compatibility checks, but do not replace runtime tests
on each operating system.

<!-- Terminal 1 
cd /home/agnigate/Desktop/agent/agnigate-thin-client
export AGNI_GATE_API_KEY=local-test-key
export AGNI_GATE_TEST_SERVER_PORT=18080
GOCACHE=/tmp/agnigate-go-build /usr/local/go/bin/go run -buildvcs=false ./cmd/test-server -->
<!-- 
Terminal 2
cd /home/agnigate/Desktop/agent/agnigate-thin-client
sed 's#ws://localhost:8080/ws#ws://127.0.0.1:18080/ws#' configs/agent.json > /tmp/agent-local.json
export AGNI_GATE_API_KEY=local-test-key
GOCACHE=/tmp/agnigate-go-build /usr/local/go/bin/go run -buildvcs=false ./cmd/agent -config /tmp/agent-local.json -->
