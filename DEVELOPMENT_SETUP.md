# Development Setup for Dual-Destination Agent

## Network Status (as of 2026-12-10)

### Destination 1: Local Infrastructure NMS
- **IP:** 192.168.100.40
- **Port:** 8443
- **URL:** `ws://192.168.100.40:8443/ws`
- **Status:** ⚠️ Connection refused (port not accessible)
- **Action Required:** Verify NMS server is running and WebSocket endpoint is exposed

### Destination 2: Central Cloud NMS
- **IP:** 189.31.38.191
- **Port:** 3004
- **URL:** `ws://189.31.38.191:3004/ws`
- **Status:** ⚠️ Port open but requires HTTP Basic Auth
- **Server:** nginx/1.28.3 (Ubuntu)
- **Issue:** Returns `401 Unauthorized` with `WWW-Authenticate: Basic realm="Restricted Access"`
- **Action Required:** 
  - Verify WebSocket endpoint path (may not be `/ws`)
  - Check if nginx is configured to forward WebSocket upgrade requests
  - Confirm authentication method (API key vs. Basic Auth)

## Critical Findings

### 1. Cloud NMS Authentication Mismatch

The agent uses `X-API-Key` header authentication:
```go
requestHeader.Set("X-API-Key", c.apiKey)
```

However, the cloud NMS server expects HTTP Basic Authentication:
```
WWW-Authenticate: Basic realm="Restricted Access"
```

**This is a blocker for telemetry delivery.**

### 2. WebSocket Endpoint Verification Needed

The `/ws` endpoint on cloud NMS returns 401, which could mean:
1. The endpoint exists but requires authentication
2. The endpoint doesn't exist (nginx catches all paths)
3. WebSocket upgrades are not properly configured in nginx

### 3. Local NMS Unreachable

Port 8443 on 192.168.100.40 is closed/refused, indicating:
1. NMS server is not running
2. Firewall blocking the port
3. Service not bound to that port

## Configuration Files

### Current Development Config

**File:** `configs/agent.dual-destination.json`

```json
{
  "agent_name": "agnigate-thin-client-dev",
  "agent_id": "dev-agent-001",
  "telemetry_interval_seconds": 30,
  "heartbeat_interval_seconds": 15,
  "reconnect_initial_seconds": 1,
  "reconnect_maximum_seconds": 30,
  "queue_directory": "./data/queue",
  "queue_maximum_bytes": 268435456,
  "queue_maximum_records": 10000,
  "queue_retention_hours": 168,
  "log_level": "info",
  "destinations": [
    {
      "name": "local_nms",
      "server_url": "ws://192.168.100.40:8443/ws",
      "enabled": true
    },
    {
      "name": "cloud_nms",
      "server_url": "ws://189.31.38.191:3004/ws",
      "enabled": true
    }
  ]
}
```

### Environment Variables Required

```bash
# Per-destination API keys
export AGNI_GATE_API_KEY_LOCAL_NMS="your-local-nms-api-key"
export AGNI_GATE_API_KEY_CLOUD_NMS="your-cloud-nms-api-key"

# Or use a global key (applies to both if destination keys not set)
export AGNI_GATE_API_KEY="global-api-key"
```

## Running the Agent

### Build

```bash
cd /home/agnigate/Desktop/agent/agnigate-thin-client
go build -o dist/agnigate-thin-client-linux-amd64 ./cmd/agent
```

### Run with Development Config

```bash
# Set API keys
export AGNI_GATE_API_KEY_LOCAL_NMS="local-secret"
export AGNI_GATE_API_KEY_CLOUD_NMS="cloud-secret"

# Run agent
./dist/agnigate-thin-client-linux-amd64 -config configs/agent.dual-destination.json
```

### Expected Behavior (Current State)

**What will happen:**
1. Agent starts and loads configuration successfully
2. Creates two independent WebSocket clients (local_nms, cloud_nms)
3. Both clients attempt connection:
   - `local_nms` → Connection refused (immediate failure, retry with backoff)
   - `cloud_nms` → Connection succeeds (TCP), but WebSocket upgrade fails with 401
4. Telemetry is collected and queued in both destination queues:
   - `./data/queue/local_nms/`
   - `./data/queue/cloud_nms/`
5. Delivery loops retry with exponential backoff (1s → 2s → 4s → 8s → ... → 30s)
6. No telemetry is delivered until authentication/connectivity issues are resolved

**Expected logs:**
```
level=INFO msg="agent starting" agent_id=dev-agent-001 telemetry_interval_seconds=30
level=WARN msg="websocket connection failed" destination=local_nms status_code=0
level=WARN msg="websocket connection failed" destination=cloud_nms status_code=401
level=INFO msg="telemetry queued" destination=local_nms message_id=abc123... queue_records=1
level=INFO msg="telemetry queued" destination=cloud_nms message_id=abc123... queue_records=1
level=WARN msg="websocket disconnected; reconnecting" destination=local_nms
level=WARN msg="websocket disconnected; reconnecting" destination=cloud_nms
```

## Troubleshooting Steps

### 1. Verify Local NMS is Running

```bash
# Check if service is running
ssh user@192.168.100.40 'systemctl status nms-service'

# Check if port is listening
ssh user@192.168.100.40 'ss -tlnp | grep 8443'

# Check firewall
ssh user@192.168.100.40 'sudo iptables -L -n | grep 8443'
```

### 2. Verify Cloud NMS WebSocket Endpoint

**Test with wscat (WebSocket client):**
```bash
# Install wscat
npm install -g wscat

# Test WebSocket connection with API key
wscat -c ws://189.31.38.191:3004/ws -H "X-API-Key: your-api-key"

# Or test with Basic Auth if that's what's needed
wscat -c ws://username:password@189.31.38.191:3004/ws
```

**Check nginx configuration on cloud NMS:**
```bash
ssh user@189.31.38.191 'sudo cat /etc/nginx/sites-enabled/default | grep -A 20 "/ws"'
```

Expected nginx config for WebSocket:
```nginx
location /ws {
    proxy_pass http://localhost:backend_port;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "Upgrade";
    proxy_set_header Host $host;
    proxy_set_header X-API-Key $http_x_api_key;
}
```

### 3. Test Authentication Method

**If cloud NMS uses Basic Auth instead of API keys:**

The agent currently only supports `X-API-Key` header authentication. If the NMS requires Basic Auth, the agent code needs modification or the nginx proxy needs to convert Basic Auth to API key headers.

**Temporary workaround (nginx):**
```nginx
location /ws {
    # Remove Basic Auth requirement for WebSocket
    auth_basic off;
    
    # Or convert Basic Auth to API key
    set $api_key "";
    if ($remote_user = "agent") {
        set $api_key "agent-api-key";
    }
    proxy_set_header X-API-Key $api_key;
    
    # WebSocket upgrade
    proxy_pass http://localhost:backend_port;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "Upgrade";
}
```

### 4. Verify Queue Persistence

```bash
# Check that queues are created
ls -la ./data/queue/

# Should see:
# ./data/queue/local_nms/
# ./data/queue/cloud_nms/

# Check queued records
ls -la ./data/queue/local_nms/
ls -la ./data/queue/cloud_nms/

# Each queue will accumulate .json files until delivery succeeds
```

## Next Steps

### Before Running the Agent

1. **Start Local NMS:**
   - Ensure the service is running on 192.168.100.40:8443
   - Verify WebSocket endpoint responds: `curl -I http://192.168.100.40:8443/ws`

2. **Configure Cloud NMS Authentication:**
   - **Option A:** Modify nginx to accept `X-API-Key` header
   - **Option B:** Modify agent to support Basic Auth (requires code changes)
   - **Option C:** Use nginx to proxy/convert authentication

3. **Confirm WebSocket Endpoints:**
   - Test with `wscat` or equivalent WebSocket client
   - Verify upgrade headers are accepted
   - Confirm telemetry message format is compatible

4. **Set API Keys:**
   - Obtain valid API keys for both destinations
   - Set environment variables
   - Or configure in a secure secrets management system

### After Running the Agent

1. **Monitor Logs:**
   ```bash
   ./dist/agnigate-thin-client-linux-amd64 -config configs/agent.dual-destination.json 2>&1 | tee agent.log
   ```

2. **Check Connection Status:**
   - Look for `websocket connected` messages
   - Verify no continuous connection failures

3. **Verify Telemetry Delivery:**
   - Check NMS server logs for received telemetry
   - Monitor queue directories (should drain when delivery succeeds)
   - Use `get_agent_status` command to check per-destination status

4. **Confirm Independent Operation:**
   - Stop one NMS server → verify other continues to receive telemetry
   - Check that queues remain isolated

## Testing with Mock Servers

If NMS servers are not ready, test with local mock servers:

```bash
# Terminal 1: Local mock (simulating 192.168.100.40:8443)
AGNI_GATE_API_KEY=local-secret AGNI_GATE_TEST_SERVER_PORT=8443 \
  go run cmd/test-server/main.go

# Terminal 2: Cloud mock (simulating 189.31.38.191:3004)
AGNI_GATE_API_KEY=cloud-secret AGNI_GATE_TEST_SERVER_PORT=3004 \
  go run cmd/test-server/main.go

# Terminal 3: Update config to use localhost
# Edit configs/agent.dual-destination.json:
# "server_url": "ws://127.0.0.1:8443/ws"  # local_nms
# "server_url": "ws://127.0.0.1:3004/ws"  # cloud_nms

# Then run agent
export AGNI_GATE_API_KEY_LOCAL_NMS=local-secret
export AGNI_GATE_API_KEY_CLOUD_NMS=cloud-secret
./dist/agnigate-thin-client-linux-amd64 -config configs/agent.dual-destination.json
```

Both mock servers will log received telemetry and acknowledge all messages.

## Production Deployment Checklist

- [ ] Both NMS servers are running and reachable
- [ ] WebSocket endpoints are exposed and accepting connections
- [ ] Authentication method matches agent implementation (X-API-Key)
- [ ] API keys are provisioned and secure
- [ ] Queue directories have adequate disk space
- [ ] Firewall rules allow agent → NMS connections
- [ ] nginx (if used) is configured for WebSocket upgrade
- [ ] Log aggregation is configured to capture per-destination status
- [ ] Monitoring is set up for queue depth and delivery failures
- [ ] Backup/restore plan for queued telemetry exists

## Known Limitations

1. **Authentication:** Agent only supports `X-API-Key` header (no Basic Auth)
2. **TLS:** Development uses `ws://` (unencrypted); production should use `wss://`
3. **Endpoint discovery:** Agent requires explicit WebSocket endpoint URLs
4. **Health checks:** No built-in health/readiness endpoint (use logs/status command)

## Contact

For NMS server configuration questions:
- Local NMS: Check with infrastructure team for 192.168.100.40
- Cloud NMS: Check with cloud operations team for 189.31.38.191

For agent issues:
- Review logs in `agent.log`
- Check queue directories for accumulation
- Verify network connectivity with `nc -zv <IP> <PORT>`
