#!/usr/bin/env bash
# Start/restart the WeChat bridge. Preferred: systemd unit (below).
# Fallback if systemd unit is gone (e.g. after VM replacement):
#   nohup python3 ~/workspace/wechat-bridge/bridge.py serve >> ~/workspace/wechat-bridge/bridge.log 2>&1 &
# Speed (2026-12-11): hook polls every 5s (tool minimum); bridge sends an
# instant ack 「收到啦，正在想…」 on queueing, throttled to 1 per 60s.
# Disable ack: set WECHAT_BRIDGE_ACK=0 in the unit Environment (or export
# before nohup). Tune: WECHAT_BRIDGE_ACK_INTERVAL / WECHAT_BRIDGE_ACK_TEXT.
set -euo pipefail
if systemctl cat wechat-bridge.service >/dev/null 2>&1; then
  systemctl restart wechat-bridge.service
  systemctl --no-pager status wechat-bridge.service | head -12
else
  echo "systemd unit missing; starting with nohup"
  nohup python3 "$HOME/workspace/wechat-bridge/bridge.py" serve >> "$HOME/workspace/wechat-bridge/bridge.log" 2>&1 &
  echo "pid $!"
fi
