#!/usr/bin/env python3
"""Read-only self-check for the WeChat ClawBot bridge (MLTW doctor idea).

Checks only; never restarts, never sends, never prints tokens.
Exit 0 when no FAIL, 1 otherwise. WARN does not fail the run.
Usage: python3 doctor.py [bridge_dir]
"""
import json
import os
import sys
from datetime import datetime, timezone

BRIDGE_DIR = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(
    os.path.abspath(__file__))
results = []


def check(name, ok, detail="", warn=False):
    level = "PASS" if ok else ("WARN" if warn else "FAIL")
    results.append((level, name, detail))
    print(f"[{level}] {name}" + (f" - {detail}" if detail else ""))


def age_sec(iso):
    if not iso:
        return None
    try:
        return (datetime.now(timezone.utc)
                - datetime.fromisoformat(iso)).total_seconds()
    except Exception:
        return None


def read(name):
    try:
        with open(os.path.join(BRIDGE_DIR, name), encoding="utf-8") as f:
            return f.read()
    except OSError:
        return ""


# state + serve
state = {}
try:
    state = json.loads(read("state.json") or "{}")
    check("state.json readable", bool(state))
except Exception as e:
    check("state.json readable", False, str(e))

pid = read("bridge.pid").strip()
alive = bool(pid) and os.path.exists(f"/proc/{pid}")
check("serve alive", alive, f"pid={pid or 'none'}")
check("state polling/starting/error",
      state.get("status") in ("polling", "starting", "error"),
      f"status={state.get('status')}")
poll_age = age_sec(state.get("last_poll_ok"))
check("last_poll_ok fresh (<180s)",
      poll_age is not None and poll_age < 180,
      f"age={poll_age:.0f}s" if poll_age is not None else "missing")
in_age = age_sec(state.get("last_inbound_at"))
check("recent inbound seen", in_age is not None,
      f"age={in_age/3600:.1f}h" if in_age is not None else "none",
      warn=True)

# queue backlog: oldest unprocessed must be <=600s (watchdog rule)
entries, bad = [], 0
for line in read("queue.jsonl").splitlines():
    line = line.strip()
    if not line:
        continue
    try:
        entries.append(json.loads(line))
    except Exception:
        bad += 1
pending = [e for e in entries if not e.get("processed")]
oldest = max((age_sec(e.get("ts")) or 0 for e in pending), default=0)
check("queue readable", bad == 0, f"total={len(entries)} bad={bad}")
check("queue backlog <=600s", oldest <= 600,
      f"pending={len(pending)} oldest={oldest:.0f}s")

# errcode -14 (token expired) in recent log tail
tail = read("bridge.log").splitlines()[-500:]
hit = [ln for ln in tail if "errcode" in ln and "-14" in ln]
check("no errcode -14 in last 500 log lines", not hit,
      "token expired, user must rebind" if hit else "")

# no double consume: local primary means no altare-primary marker
check("single consumer (no altare-primary marker)",
      not os.path.exists(os.path.join(BRIDGE_DIR, "altare-primary")))

# watchdog aligned rules present in script text
wd = read("watchdog.sh")
check("watchdog: restart only on 3 criteria",
      all(s in wd for s in ("process dead", "last_poll_ok stale >180s",
                            "queue backlog >600s")))
check("watchdog: stale refresh never restarts",
      "last_session_refresh" not in wd.split("reason=")[-1]
      or "NEVER triggers a restart" in wd)

# P16: proactive sends fetch latest inbound entry at send time;
# default push carries no context_token at all.
src = read("bridge.py")
check("P16: push fetches latest entry at send time",
      src.count("entry = entries[-1]") >= 3,
      f"sites={src.count('entry = entries[-1]')}")
check("P16: push default without context_token",
      "def push(text, with_context=False)" in src
      and "if with_context else" in src)
check("P16: no stored context_token in state.json",
      "context_token" not in state)

fails = sum(1 for lv, _, _ in results if lv == "FAIL")
warns = sum(1 for lv, _, _ in results if lv == "WARN")
print(f"\n{len(results) - fails - warns} PASS, {warns} WARN, {fails} FAIL")
sys.exit(1 if fails else 0)
