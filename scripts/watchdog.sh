#!/usr/bin/env bash
# Watchdog: check the bridge, auto-restore it if the runtime restarted.
# Run every 1 minute (e.g. a Muse scheduled task / cron). Normal = silent.
# If the systemd unit vanished (VM replacement), restore it from the copy
# next to the bridge and enable+start it. errcode -14 in the log means the
# bot token expired: stop and ask the user to rebind by QR/link.
set -u
BRIDGE_DIR="${BRIDGE_HOME:-$HOME}/workspace/wechat-bridge"
status="$(python3 "$BRIDGE_DIR/bridge.py" status 2>/dev/null || true)"
if printf '%s' "$status" | grep -q '"serve_alive": true'; then
  exit 0
fi
if tail -20 "$BRIDGE_DIR/bridge.log" 2>/dev/null | grep -q 'errcode.*-14'; then
  echo "bot token expired (errcode -14); user must rebind ClawBot"
  exit 2
fi
if [ ! -f /etc/systemd/system/wechat-bridge.service ]; then
  cp "$BRIDGE_DIR/wechat-bridge.service" /etc/systemd/system/wechat-bridge.service
  systemctl daemon-reload
fi
systemctl enable --now wechat-bridge.service || systemctl restart wechat-bridge.service
sleep 5
python3 "$BRIDGE_DIR/bridge.py" status
