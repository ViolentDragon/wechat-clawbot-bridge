#!/usr/bin/env bash
# Rate-limit recovery watchdog: poll ratelimit.json every 5 min.
# When a proactive-push cooldown (or probation spacing) expires in
# daytime (10:00-22:59 Asia/Shanghai, matching proactive rounds),
# wake the worker once to send exactly one probe push. Success ->
# probation/normal, rounds resume automatically; ret=-2 -> bridge
# extends cooldown and this hook probes again at next expiry.
# No user action needed at any step.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"
export TZ="Asia/Shanghai"
RL_FILE="${WECHAT_RATELIMIT_FILE:-$HOME/workspace/wechat-bridge/ratelimit.json}"
STATE_FILE="$HATCH_HOOK_STATE_DIR/wechat-ratelimit-recovery.json"
hour=$((10#$(date +%H)))
if [ "$hour" -lt 10 ] || [ "$hour" -gt 22 ]; then
  silent "night: probe waits for daytime" "{\"hour\":$hour}"
  exit 0
fi
due_key="$(python3 - "$RL_FILE" <<'PY'
import json, sys, time
try:
    st = json.load(open(sys.argv[1]))
except Exception:
    print(""); sys.exit(0)
now = time.time()
if st.get("phase") == "cooldown" and now >= float(st.get("cooldown_until") or 0):
    print(f"cooldown:{st.get('limited_at')}")
elif st.get("phase") == "probation" and now >= float(st.get("next_allowed_at") or 0):
    print(f"probation:{st.get('next_allowed_at')}")
else:
    print("")
PY
)"
if [ -z "$due_key" ]; then
  silent "no probe due" '{}'
  exit 0
fi
# Dedupe: one wake per due key per 30 min (worker may still be
# composing; if it never sent, re-wake after 30 min).
now_epoch=$(date +%s)
last_key=""; last_at=0
if [ -f "$STATE_FILE" ]; then
  last_key="$(jq -r '.key // ""' "$STATE_FILE" 2>/dev/null || echo "")"
  last_at="$(jq -r '.at // 0' "$STATE_FILE" 2>/dev/null || echo 0)"
fi
if [ "$last_key" = "$due_key" ] && [ $((now_epoch - last_at)) -lt 1800 ]; then
  silent "probe already woken for this cooldown" "{\"key\":\"$due_key\"}"
  exit 0
fi
if [ "${HATCH_HOOK_DRY_RUN:-0}" = "1" ]; then
  silent "dry run: would wake probe" "{\"key\":\"$due_key\"}"
  exit 0
fi
mkdir -p "$(dirname "$STATE_FILE")"
printf '{"key":"%s","at":%s}\n' "$due_key" "$now_epoch" > "$STATE_FILE.tmp" && mv "$STATE_FILE.tmp" "$STATE_FILE"
wake "ratelimit cooldown expired: auto probe push" "{\"key\":\"$due_key\"}"
