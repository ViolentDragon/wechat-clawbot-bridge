#!/usr/bin/env bash
# Watchdog: check the bridge, auto-restore it if the runtime restarted.
# Run every 1 minute (e.g. a Muse scheduled task / cron). Normal = silent.
# If the systemd unit vanished (VM replacement), restore it from the copy
# next to the bridge and enable+start it. errcode -14 in the log means the
# bot token expired: stop and ask the user to rebind by QR/link.
set -u
BRIDGE_DIR="${BRIDGE_HOME:-$HOME}/workspace/wechat-bridge"
# Cutover in progress (fresh lock): do nothing, the cutover script
# owns stopping/starting and will roll back itself on failure.
if [ -f "$BRIDGE_DIR/altare-cutover.lock" ] && [ $(( $(date +%s) - $(stat -c %Y "$BRIDGE_DIR/altare-cutover.lock") )) -lt 300 ]; then
  exit 0
fi
# Altare-primary mode: Altare is the only getupdates consumer; local
# serve must stay stopped. Check remote health, pull its queue locally,
# try one remote restart, and only fall back to local serve if Altare
# stays unhealthy (removing the marker first, so never both consume).
if [ -f "$BRIDGE_DIR/altare-primary" ]; then
  if bash "$BRIDGE_DIR/altare-relay.sh" health >/dev/null 2>&1; then
    python3 "$BRIDGE_DIR/altare-sync.py" 0 >/dev/null 2>&1 || true
    exit 0
  fi
  # Remote health also flags pending backlog, but a reply sent via the
  # local bridge marks only the local queue processed; the remote flag
  # stays pending forever (2026-12-12). If remote polling/session are
  # fresh and, after sync, the local queue has nothing unprocessed,
  # that backlog is already replied to: healthy, do not restart.
  python3 "$BRIDGE_DIR/altare-sync.py" 0 >/dev/null 2>&1 || true
  if bash "$BRIDGE_DIR/altare-relay.sh" status 2>/dev/null | python3 -c '
import json, sys
from datetime import datetime, timezone
try:
    st = json.load(sys.stdin)
    now = datetime.now(timezone.utc)
    def age(key):
        v = st.get(key)
        return (now - datetime.fromisoformat(v)).total_seconds() if v else 1e9
    ok = (st.get("serve_alive") and st.get("state_status") in ("polling", "starting")
          and age("last_poll_ok") < 180
          and not st.get("last_session_refresh_error"))
except Exception:
    ok = False
sys.exit(0 if ok else 1)
' && python3 "$BRIDGE_DIR/bridge.py" status 2>/dev/null | grep -q '"queue_unprocessed": 0'; then
    exit 0
  fi
  echo "altare bridge unhealthy; trying remote restart"
  # Kill the old serve first and wait for it to exit (SIGTERM is only
  # honored after the current ~18s long-poll); starting a new serve
  # while the old holds the single-instance lock just exits, leaving
  # the stale session in place (2026-12-12 restart loop).
  bash "$BRIDGE_DIR/altare-relay.sh" ssh 'kill $(cat /root/workspace/wechat-bridge/bridge.pid) 2>/dev/null; for i in $(seq 1 30); do kill -0 $(cat /root/workspace/wechat-bridge/bridge.pid) 2>/dev/null || break; sleep 1; done; BRIDGE_HOME=/root HOME=/root WECHAT_BRIDGE_ACK=0 WECHAT_BRIDGE_QUICK=0 WECHAT_BRIDGE_REFRESH_SEC=0 WECHAT_BRIDGE_POLL_CAP_SEC=35 setsid nohup /usr/bin/python3 /root/workspace/wechat-bridge/bridge.py serve >>/root/workspace/wechat-bridge/bridge.log 2>&1 < /dev/null &' >/dev/null 2>&1 || true
  sleep 25
  if bash "$BRIDGE_DIR/altare-relay.sh" health >/dev/null 2>&1; then
    python3 "$BRIDGE_DIR/altare-sync.py" 0 >/dev/null 2>&1 || true
    echo "altare bridge recovered remotely"
    exit 0
  fi
  echo "altare bridge still unhealthy; falling back to local serve"
  # Pull whatever Altare queued before local takes over, then confirm
  # remote serve is not alive before starting local (no double consume).
  python3 "$BRIDGE_DIR/altare-sync.py" 0 >/dev/null 2>&1 || true
  if bash "$BRIDGE_DIR/altare-relay.sh" status 2>/dev/null | grep -q '"serve_alive": true'; then
    echo "remote serve still alive but unhealthy; not starting local"
    exit 1
  fi
  rm -f "$BRIDGE_DIR/altare-primary"
  # fall through to local restore below
fi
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
    ok = (st.get("serve_alive") and st.get("state_status") in ("polling", "starting")
          and age("last_poll_ok") < 180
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
