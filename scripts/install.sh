#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(CDPATH= cd -- "$script_dir/.." && pwd)
binary=${1:-"$project_dir/dist/agnigate-agent-linux-amd64"}
if [ "$(id -u)" -ne 0 ]; then
  echo "Run this installer with sudo: sudo $0 [path-to-linux-amd64-binary]" >&2
  exit 1
fi
if [ ! -f "$binary" ]; then
  echo "Agent binary not found: $binary (run scripts/build-linux-amd64.sh first)" >&2
  exit 1
fi
if [ -L /etc/agnigate-agent ] || [ -L /opt/agnigate-agent ]; then
  echo "Refusing to install through a symlinked deployment directory." >&2
  exit 1
fi

install -d -o root -g root -m 0755 /opt/agnigate-agent
install -o root -g root -m 0755 "$binary" /opt/agnigate-agent/agnigate-agent

if ! getent group agnigate-agent >/dev/null 2>&1; then
  groupadd --system agnigate-agent
fi
if ! id agnigate-agent >/dev/null 2>&1; then
  useradd --system --gid agnigate-agent --home-dir /var/lib/agnigate-agent --create-home --shell /usr/sbin/nologin agnigate-agent
fi
install -d -o root -g agnigate-agent -m 0750 /etc/agnigate-agent
if [ -L /etc/agnigate-agent/agent.json ] || [ -L /etc/agnigate-agent/agent.env ]; then
  echo "Refusing to follow a symlinked agent configuration or environment file." >&2
  exit 1
fi
if [ ! -e /etc/agnigate-agent/agent.json ]; then
  install -o root -g agnigate-agent -m 0640 "$project_dir/configs/agent.ubuntu.json" /etc/agnigate-agent/agent.json
  echo "Created /etc/agnigate-agent/agent.json; set a unique agent_id and production wss:// server_url."
else
  echo "Preserved existing /etc/agnigate-agent/agent.json"
fi
chown root:agnigate-agent /etc/agnigate-agent/agent.json
chmod 0640 /etc/agnigate-agent/agent.json
if [ ! -e /etc/agnigate-agent/agent.env ]; then
  install -o root -g agnigate-agent -m 0640 /dev/null /etc/agnigate-agent/agent.env
  echo '# Set AGNI_GATE_API_KEY=your-key in this file.' > /etc/agnigate-agent/agent.env
  chown root:agnigate-agent /etc/agnigate-agent/agent.env
  chmod 0640 /etc/agnigate-agent/agent.env
else
  echo "Preserved existing /etc/agnigate-agent/agent.env"
fi
chown root:agnigate-agent /etc/agnigate-agent/agent.env
chmod 0640 /etc/agnigate-agent/agent.env
install -d -o agnigate-agent -g agnigate-agent -m 0700 /var/lib/agnigate-agent/queue
install -o root -g root -m 0644 "$project_dir/deploy/systemd/agnigate-agent.service" /etc/systemd/system/agnigate-agent.service
systemctl daemon-reload

cat <<'EOF'
Agent files installed. Review agent.json and set AGNI_GATE_API_KEY in agent.env.
The service was not enabled or started. After configuration, run:
  sudo systemctl enable --now agnigate-agent
EOF
