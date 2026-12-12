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
entries = []
for line in open(queue, encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    try:
        entries.append(json.loads(line))
    except Exception:
        continue
# Include recent context + every pending message in the payload so the
# woken worker can reply immediately without a separate queue-read
# tool round-trip (saves seconds; continuity is preserved).
# Batch claim: if any unprocessed message was woken in the last 90s, a
# worker is already replying — stay silent so a second worker does not
# send an overlapping, repetitive reply (2026-12-12 incident: two
# workers answered the same batch). Once it is processed, the next
# poll wakes for whatever arrived meanwhile; after 90s unprocessed,
# re-wake as a retry.
unprocessed = [e for e in entries if not e.get("processed")]
if unprocessed and any(now - last_wake.get(str(e.get("id")), 0) < 90
                       for e in unprocessed):
    pending = []
else:
    pending = unprocessed
if pending:
    first = pending[0]
    context = [{"user": str(e.get("text", ""))[:200],
                "angel_reply": str(e.get("reply_text", ""))[:300]}
               for e in entries[-8:] if e.get("processed")]
    print(json.dumps({
        "id": str(first["id"]), "text": first.get("text", ""),
        "ts": first.get("ts", ""),
        "media_paths": first.get("media_paths", []),
        "pending": [{"id": str(e["id"]), "text": e.get("text", ""),
                     "media_paths": e.get("media_paths", [])}
                    for e in pending],
        "recent_context": context,
    }, ensure_ascii=False))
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
