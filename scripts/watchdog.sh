#!/usr/bin/env bash
# Watchdog: check the bridge, auto-restore it if the runtime restarted.
# Run every 1 minute (e.g. a Muse scheduled task / cron). Normal = silent.
# If the systemd unit vanished (VM replacement), restore it from the copy
# next to the bridge and enable+start it. errcode -14 in the log means the
# bot token expired: stop and ask the user to rebind by QR/link.
set -u
BRIDGE_DIR="${BRIDGE_HOME:-$HOME}/workspace/wechat-bridge"
status="$(python3 "$BRIDGE_DIR/bridge.py" status 2>/dev/null || true)"
# Healthy means more than alive: polling must be fresh AND the iLink
# session must have been renewed recently. A stale session returns
# msgs=0 forever while looking perfectly healthy (2026-12-12 incident),
# so a missing/old last_session_refresh also triggers a restart.
if printf '%s' "$status" | python3 -c '
import json, sys
from datetime import datetime, timezone
try:
    st = json.load(sys.stdin)
    now = datetime.now(timezone.utc)
    def age(key):
        v = st.get(key)
        return (now - datetime.fromisoformat(v)).total_seconds() if v else 1e9
    ok = (st.get("serve_alive") and st.get("state_status") == "polling"
          and age("last_poll_ok") < 180
          and age("last_session_refresh") < 420
          and not st.get("last_session_refresh_error"))
except Exception:
    ok = False
sys.exit(0 if ok else 1)
'; then
  exit 0
fi
echo "bridge unhealthy or session stale; restarting"
if tail -20 "$BRIDGE_DIR/bridge.log" 2>/dev/null | grep -q 'errcode.*-14'; then
  echo "bot token expired (errcode -14); user must rebind ClawBot"
  exit 2
fi
if [ ! -f /etc/systemd/system/wechat-bridge.service ]; then
  cp "$BRIDGE_DIR/wechat-bridge.service" /etc/systemd/system/wechat-bridge.service
  systemctl daemon-reload
fi
systemctl enable wechat-bridge.service >/dev/null 2>&1 || true
systemctl restart wechat-bridge.service
sleep 5
python3 "$BRIDGE_DIR/bridge.py" status
