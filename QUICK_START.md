# Quick Start: Dual-Destination Agent

## ⚠️ Current Status

**Local NMS (192.168.100.40:8443):** Connection refused  
**Cloud NMS (189.31.38.191:3004):** Port open, but requires HTTP Basic Auth (agent uses API key)

**Action required before running:** Verify NMS server WebSocket endpoints and authentication.

## Run the Agent (Development)

```bash
cd /home/agnigate/Desktop/agent/agnigate-thin-client

# Set API keys
export AGNI_GATE_API_KEY_LOCAL_NMS="your-local-api-key"
export AGNI_GATE_API_KEY_CLOUD_NMS="your-cloud-api-key"

# Run
./dist/agnigate-thin-client-linux-amd64 -config configs/agent.dual-destination.json
```

## Configuration

**File:** `configs/agent.dual-destination.json`

**Destinations:**
- `local_nms` → `ws://192.168.100.40:8443/ws`
- `cloud_nms` → `ws://189.31.38.191:3004/ws`

## Verify Connectivity

```bash
# Test Local NMS
nc -zv 192.168.100.40 8443

# Test Cloud NMS
nc -zv 189.31.38.191 3004

# Check WebSocket endpoints
curl -v -H "X-API-Key: test" http://192.168.100.40:8443/ws
curl -v -H "X-API-Key: test" http://189.31.38.191:3004/ws
```

## Expected Behavior

**When NMS servers are not ready:**
- Agent starts successfully
- Telemetry is collected and queued locally
- Connection attempts retry with backoff (1s → 30s)
- Queues accumulate in `./data/queue/local_nms/` and `./data/queue/cloud_nms/`
- Logs show connection failures

**When NMS servers are ready:**
- WebSocket connections established
- Telemetry delivered to both destinations
- Queues drain
- Logs show successful delivery

## Monitor Logs

```bash
./dist/agnigate-thin-client-linux-amd64 -config configs/agent.dual-destination.json 2>&1 | tee agent.log

# In another terminal, watch queues
watch -n 1 'ls -lh ./data/queue/local_nms/ ./data/queue/cloud_nms/'
```

## Troubleshooting

**"Connection refused" for local_nms:**
→ NMS server not running or port blocked

**"401 Unauthorized" for cloud_nms:**
→ Authentication mismatch (server expects Basic Auth, agent sends X-API-Key)

**Queues growing:**
→ Normal when NMS servers are unreachable; telemetry will deliver when connection restored

**No logs:**
→ Check log_level in config (should be "info" or "debug")

## Full Documentation

- **Development Setup:** `DEVELOPMENT_SETUP.md`
- **User Guide:** `DUAL_DESTINATION_GUIDE.md`
- **Implementation Report:** `IMPLEMENTATION_REPORT.md`
