#!/bin/sh
set -eu

if [ "$(id -u)" -ne 0 ]; then
  echo "Run this uninstaller with sudo: sudo $0" >&2
  exit 1
fi
printf '%s\n' 'This removes the service unit and installed binary. Configuration and queued telemetry under /etc/agnigate-agent and /var/lib/agnigate-agent are preserved.'
printf '%s' 'Continue? [y/N] '
read answer
case "$answer" in
  y|Y|yes|YES) ;;
  *) echo 'Uninstall cancelled.'; exit 0 ;;
esac
systemctl disable --now agnigate-agent 2>/dev/null || true
rm -f /etc/systemd/system/agnigate-agent.service
rm -f /opt/agnigate-agent/agnigate-agent
systemctl daemon-reload
rmdir /opt/agnigate-agent 2>/dev/null || true
echo 'Removed service unit and binary. Configuration, credentials, service account, and telemetry queue were preserved.'
