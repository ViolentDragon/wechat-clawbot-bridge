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

# First unprocessed entry not already woken for
ENTRY="$(python3 - "$QUEUE" "$SEEN_FILE" <<'PY'
import json, sys
queue, seen_file = sys.argv[1], sys.argv[2]
seen = set(open(seen_file).read().split())
for line in open(queue, encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    try:
        e = json.loads(line)
    except Exception:
        continue
    if not e.get("processed") and str(e.get("id")) not in seen:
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
  echo "$ID" >> "$SEEN_FILE"
fi
wake "new WeChat ClawBot message for Muse" "$ENTRY"
