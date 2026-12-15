#!/usr/bin/env python3
"""Pull Altare bridge queue into local queue (Altare-primary mode).

Local serve must NOT run in this mode; Altare is the only getupdates
consumer. This sync only merges queue entries (processed state is OR-ed,
local reply info wins) and pulls inbound media files, mapping remote
/root/workspace/wechat-bridge/media/... paths to the local media dir.
It never prints tokens/context_tokens.
"""
import fcntl, json, os, subprocess, sys, tempfile, time

BRIDGE_DIR = os.path.expanduser("~/workspace/wechat-bridge")
QUEUE = os.path.join(BRIDGE_DIR, "queue.jsonl")
MARKER = os.path.join(BRIDGE_DIR, "altare-primary")
LOCK = os.path.join(BRIDGE_DIR, ".altare-sync.lock")
STAMP = os.path.join(BRIDGE_DIR, ".altare-sync.stamp")
RELAY = os.path.join(BRIDGE_DIR, "altare-relay.sh")
REMOTE_MEDIA_PREFIX = "/root/workspace/wechat-bridge/media/"
LOCAL_MEDIA = os.path.join(BRIDGE_DIR, "media")

def load(path):
    out = []
    if os.path.exists(path):
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
    return out

def atomic_write(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(data); f.flush(); os.fsync(f.fileno())
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)

def main():
    if not os.path.exists(MARKER):
        return 0
    min_interval = float(sys.argv[1]) if len(sys.argv) > 1 else 0
    lockf = open(LOCK, "w")
    try:
        fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return 0  # another sync in progress
    if min_interval and os.path.exists(STAMP):
        if time.time() - os.path.getmtime(STAMP) < min_interval:
            return 0
    with tempfile.TemporaryDirectory() as td:
        remote_q = os.path.join(td, "queue.jsonl")
        r = subprocess.run(["bash", RELAY, "pull-queue", remote_q],
                           capture_output=True, text=True, timeout=60)
        if r.returncode != 0:
            print("altare-sync: pull failed", file=sys.stderr)
            return 1
        remote = load(remote_q)
        local = load(QUEUE)
        by_id = {}
        order = []
        for e in local + remote:
            eid = str(e.get("id"))
            if eid not in by_id:
                by_id[eid] = dict(e); order.append(eid)
            else:
                cur = by_id[eid]
                # processed wins; keep reply info from whichever has it
                if e.get("processed") and not cur.get("processed"):
                    cur.update(e)
                elif cur.get("processed") and not e.get("processed"):
                    pass
                else:
                    for k, v in e.items():
                        cur.setdefault(k, v)
        merged = [by_id[i] for i in order]
        # Pull media for entries whose files are only on Altare.
        for e in merged:
            paths = e.get("media_paths") or []
            new_paths = []
            for p in paths:
                if isinstance(p, str) and p.startswith(REMOTE_MEDIA_PREFIX):
                    rel = p[len(REMOTE_MEDIA_PREFIX):]
                    dest = os.path.join(LOCAL_MEDIA, rel)
                    if not os.path.exists(dest):
                        os.makedirs(os.path.dirname(dest), exist_ok=True)
                        subprocess.run(
                            ["bash", RELAY, "ssh",
                             f"cat {p!r}"],
                            stdout=open(dest + ".part", "wb"),
                            stderr=subprocess.DEVNULL, timeout=120)
                        if os.path.exists(dest + ".part") and os.path.getsize(dest + ".part") > 0:
                            os.replace(dest + ".part", dest)
                        elif os.path.exists(dest + ".part"):
                            os.remove(dest + ".part")
                    new_paths.append(dest if os.path.exists(dest) else p)
                else:
                    new_paths.append(p)
            if paths:
                e["media_paths"] = new_paths
        atomic_write(QUEUE, "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in merged))
        # Push processed markers back to Altare (append-only file the
        # remote bridge.py honors in queue_entries). Replies mark only
        # the local queue; without this the remote health/typing/
        # watchdog see a permanent pending backlog and restart loops.
        pushed_file = os.path.join(BRIDGE_DIR, ".altare-pushed-processed.json")
        try:
            pushed = set(json.load(open(pushed_file, encoding="utf-8")))
        except Exception:
            pushed = set()
        done = {str(e.get("id")) for e in merged if e.get("processed")}
        new_done = sorted(done - pushed)
        if new_done:
            payload = "".join(i + "\n" for i in new_done)
            r = subprocess.run(
                ["bash", RELAY, "ssh",
                 "cat >> /root/workspace/wechat-bridge/processed_ids.jsonl"],
                input=payload, capture_output=True, text=True, timeout=60)
            if r.returncode == 0:
                pushed |= set(new_done)
                with open(pushed_file, "w", encoding="utf-8") as f:
                    json.dump(sorted(pushed), f)
    open(STAMP, "w").close()
    return 0

if __name__ == "__main__":
    sys.exit(main())
