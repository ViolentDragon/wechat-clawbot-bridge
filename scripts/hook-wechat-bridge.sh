#!/usr/bin/env bash
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

QUEUE="$HOME/workspace/wechat-bridge/queue.jsonl"
STATE_DIR="$HOME/hooks/state"
mkdir -p "$STATE_DIR"
SEEN_FILE="$STATE_DIR/wechat-bridge-seen.txt"
touch "$SEEN_FILE"

if [ ! -f "$QUEUE" ]; then
  silent "no wechat queue yet" '{}'
  exit 0
fi

# First unprocessed entry not woken for in the last 120 seconds.
# (Re-wake stale unprocessed entries so a failed worker round
#  does not leave a message unanswered forever.)
ENTRY="$(python3 - "$QUEUE" "$SEEN_FILE" <<'PY'
import json, sys, time
queue, seen_file = sys.argv[1], sys.argv[2]
now = time.time()
last_wake = {}
for line in open(seen_file):
    parts = line.split()
    if len(parts) == 2:
        try:
            last_wake[parts[0]] = float(parts[1])
        except ValueError:
            pass
    elif len(parts) == 1:
        last_wake[parts[0]] = 0
for line in open(queue, encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    try:
        e = json.loads(line)
    except Exception:
        continue
    if not e.get("processed") and now - last_wake.get(str(e.get("id")), 0) > 120:
        print(json.dumps({"id": str(e["id"]), "text": e.get("text", ""), "ts": e.get("ts", "")}, ensure_ascii=False))
        break
PY
)"

if [ -z "$ENTRY" ]; then
  silent "no new wechat messages" '{}'
  exit 0
fi

ID="$(printf '%s' "$ENTRY" | jq -r '.id')"
if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
  echo "$ID $(date +%s)" >> "$SEEN_FILE"
fi
wake "new WeChat ClawBot message for Muse" "$ENTRY"
