#!/usr/bin/env python3
"""WeChat ClawBot (iLink) -> Muse bridge.

Protocol implemented from Tencent's official @tencent-weixin/openclaw-weixin
plugin source (v2.4.10, src/api/api.ts, src/monitor/monitor.ts,
src/messaging/send.ts, src/auth/accounts.ts):
  POST {baseUrl}/ilink/bot/getupdates   {get_updates_buf, base_info}
  POST {baseUrl}/ilink/bot/sendmessage  {msg:{...}, base_info}
  POST {baseUrl}/ilink/bot/msg/notifystart|notifystop, getconfig, sendtyping
Headers: Authorization: Bearer <bot token>, AuthorizationType: ilink_bot_token,
X-WECHAT-UIN: base64(decimal random uint32), iLink-App-Id: bot,
iLink-App-ClientVersion: (major<<16)|(minor<<8)|patch of plugin version.
Credentials are read from the plugin's saved account file; never printed.
"""
import argparse, base64, fcntl, hashlib, http.client, json, os, random, re, signal, socket, subprocess, sys, tempfile, threading, time, urllib.parse, urllib.request, urllib.error, uuid
from datetime import datetime, timezone

HOME = os.environ.get("BRIDGE_HOME") or ("/home/hatch" if os.path.isdir("/home/hatch/.openclaw") else os.path.expanduser("~"))
BRIDGE_DIR = os.path.join(HOME, "workspace", "wechat-bridge")
QUEUE = os.path.join(BRIDGE_DIR, "queue.jsonl")
STATE = os.path.join(BRIDGE_DIR, "state.json")
LOG = os.path.join(BRIDGE_DIR, "bridge.log")
PIDFILE = os.path.join(BRIDGE_DIR, "bridge.pid")
ACCOUNTS_DIR = os.path.join(HOME, ".openclaw", "openclaw-weixin")
PLUGIN_VERSION = "2.4.10"
STALE_TOKEN_ERRCODE = -14
# Instant ack: sent as soon as a message is queued so the user sees a
# response in ~1s while Muse composes the real reply. Disable with
# WECHAT_BRIDGE_ACK=0; throttle via WECHAT_BRIDGE_ACK_INTERVAL (seconds).
ACK_ENABLED = os.environ.get("WECHAT_BRIDGE_ACK", "1").lower() not in ("0", "false", "off", "no")
ACK_INTERVAL = float(os.environ.get("WECHAT_BRIDGE_ACK_INTERVAL", "60"))
# Rotate ack wording (user request 2026-12-11: don't repeat the same
# phrase every time); WECHAT_BRIDGE_ACK_TEXT still forces a single text.
ACK_TEXTS = [
    "收到啦，正在想…",
    "嗯，我看到了，稍等一下下～",
    "好嘞，让我想想怎么回你…",
    "来啦来啦，马上就好～",
    "知道啦，我整理一下就回你。",
    "嗯嗯，正在琢磨呢，等我一下～",
    "收到收到，我想想哦…",
    "好，我在想了，稍等片刻～",
]
ACK_TEXT = os.environ.get("WECHAT_BRIDGE_ACK_TEXT")
# Quick replies: simple greetings/acks answered instantly by the bridge
# (user-approved 2026-12-11); everything else wakes Muse herself.
# Disable with WECHAT_BRIDGE_QUICK=0.
QUICK_ENABLED = os.environ.get("WECHAT_BRIDGE_QUICK", "1").lower() not in ("0", "false", "off", "no")
QUICK_RULES = [
    (r"(你好|您好|哈喽|hello|hi|hey|早上好|下午好|晚上好|早安|午安)",
     ["你好呀，我是妲己 🦊 有什么需要我帮你的吗？", "哈喽，我在呢～今天想让我帮你做什么？"]),
    (r"(在吗|在么|在不在|你在吗|妲己|妲己在吗)",
     ["在的在的，我一直都在 🦊 说吧，什么事？"]),
    (r"(哈{2,}|呵{2,}|笑死|笑死我了|hhh+)",
     ["哈哈哈，笑什么呢？快说来让我也乐一乐 😄", "哈哈，被你传染了 😄"]),
    (r"(谢谢|多谢|感谢|辛苦了)",
     ["不客气，应该的 🦊", "别客气，有事随时喊我～"]),
    (r"(好的|好|ok|嗯|嗯嗯|知道了|收到|行|可以)",
     ["好的～", "嗯嗯，我记下了。"]),
    (r"(晚安|睡了|我睡了)",
     ["晚安，好梦 🌙 明天见。"]),
    (r"(再见|拜拜|bye|走了)",
     ["拜拜，下次见 🦊"]),
    (r"(测试|test)",
     ["测试成功，我能收到你的消息啦 ✅"]),
]

# Merged 2026-12-12 from Mango123-oss/WeChat-bridge (MIT) at the user's
# request, keeping Muse herself as the responder (no third-party fast
# model): inbound image/file/video download+decrypt, outbound media,
# native typing indicator, and >2000-char paragraph chunking.
TYPING_ENABLED = os.environ.get("WECHAT_BRIDGE_TYPING", "1").lower() not in ("0", "false", "off", "no")
CHUNK_SIZE = 2000
MAX_MEDIA_BYTES = 100 << 20  # 100 MB, same cap as the source project
MEDIA_DIR = os.path.join(BRIDGE_DIR, "media")
# Merged 2026-12-12 (round 2) from gfydfhcf/wechat-ilink-muse-bridge
# (MIT, the most-starred Muse-in-WeChat bridge), keeping Muse
# herself as responder: pre-send burst re-check, quote restoration,
# media resume-download, send-text guard, health/prune commands,
# unknown-sender pending list, single-instance serve lock.
QUOTE_CACHE = os.path.join(BRIDGE_DIR, "quote_cache.json")
QUOTE_CACHE_TTL = 30 * 86400
QUOTE_CACHE_CAP = 10000
UNKNOWN_SENDERS = os.path.join(BRIDGE_DIR, "unknown_senders.json")
SERVE_LOCK = os.path.join(BRIDGE_DIR, "serve.lock")

def quick_reply(text):
    if not QUICK_ENABLED:
        return None
    norm = re.sub(r"[\s，。！？、,.!?~～…]+", "", text.strip().lower())
    for pattern, replies in QUICK_RULES:
        if re.fullmatch(pattern, norm):
            return random.choice(replies)
    return None

def now_iso():
    return datetime.now(timezone.utc).isoformat()

def log(msg):
    line = f"{now_iso()} {msg}"
    print(line, flush=True)
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass

def atomic_write(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(data); f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)

def load_state():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:
        return {}

def save_state(st):
    atomic_write(STATE, json.dumps(st, ensure_ascii=False, indent=1))

# ---- Proactive-push rate-limit watchdog (2026-12-24, user request) ----
# iLink throttles proactive pushes (ret=-2 prepare failed) after a
# quota of sends; every further attempt while throttled just fails
# again and keeps the account hot. This guard records the throttle
# in ratelimit.json and enforces a cooldown on PROACTIVE paths only
# (push / push-media / push-voice / push-voice-file). Replies to
# inbound user messages (send / send-media / send-voice, ack, quick
# reply) are never gated, but they DO count against the quota.
# Policy: first ret=-2 -> 2h cooldown; each failed probe doubles it
# (4h, 8h, cap 12h). During cooldown proactive attempts are skipped
# locally (exit 4, RATELIMIT_COOLDOWN) without touching iLink. When
# the cooldown expires exactly one probe push is allowed; success
# enters 1h probation (one more spaced push), then normal rhythm;
# failure re-enters a longer cooldown.
#
# Quota model (2026-12-24, community-verified iLink behavior): after
# the user sends one message, the bot may send at most ~10 messages
# in 24h (replies included); exhausted quota returns ret=-2 until
# the user sends another message, which resets the quota. The
# context window also expires ~15-30 min after the last inbound.
# So the guard counts every outbound bubble since the last inbound,
# defers low-priority proactive rounds when <=2 remain (reserving
# them for important notices / replies), defers normal rounds when
# <=1 remains, and queues deferred content as pending instead of
# dropping it. A new inbound resets the counter AND the cooldown,
# then flushes pending content merged into at most 2 messages.
# Rounds run every two hours and send exactly 2 messages with all
# content fused into those two (user rule 2026-12-24); each counts
# 1 against the quota, and a proactive text over one bubble
# (CHUNK_SIZE chars) is refused so a round can never burst into
# extra bubbles.
RATELIMIT_FILE = os.path.join(BRIDGE_DIR, "ratelimit.json")
RL_BASE_SEC = float(os.environ.get("WECHAT_BRIDGE_RL_BASE_SEC", "7200"))
RL_CAP_SEC = float(os.environ.get("WECHAT_BRIDGE_RL_CAP_SEC", "43200"))
RL_PROBATION_SEC = float(os.environ.get("WECHAT_BRIDGE_RL_PROBATION_SEC", "3600"))
RL_EXIT_COOLDOWN = 4
QUOTA_LIMIT = int(os.environ.get("WECHAT_BRIDGE_QUOTA_LIMIT", "10"))
QUOTA_RESERVE = int(os.environ.get("WECHAT_BRIDGE_QUOTA_RESERVE", "2"))
QUOTA_CONTEXT_SEC = float(os.environ.get("WECHAT_BRIDGE_QUOTA_CONTEXT_SEC", "1800"))
QUOTA_EXIT_DEFERRED = 5
QUOTA_EXIT_TOO_LONG = 6
# Deferred pending content expires so stale companion chat is not
# dumped on the user days later; important notices live longer.
PENDING_TTL_SEC = {"low": 6 * 3600, "normal": 24 * 3600, "high": 72 * 3600}
PENDING_CAP = 20
PRIORITY_RANK = {"low": 0, "normal": 1, "high": 2}

def _rl_load():
    try:
        return json.load(open(RATELIMIT_FILE, encoding="utf-8"))
    except Exception:
        return {"phase": "normal", "level": 0}

def _rl_save(st):
    atomic_write(RATELIMIT_FILE, json.dumps(st, ensure_ascii=False, indent=1))

def _rl_lock():
    fd = os.open(RATELIMIT_FILE + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd

def _quota(st):
    """Quota sub-state, seeded once from state.json's last inbound."""
    q = st.get("quota")
    if not isinstance(q, dict):
        q = {"sent_in_window": 0, "window_started_at": None,
             "last_inbound_at": None, "total_counted": 0}
        try:
            v = load_state().get("last_inbound_at")
            if v:
                ts = datetime.fromisoformat(v).timestamp()
                q["last_inbound_at"] = ts
                q["window_started_at"] = ts
        except Exception:
            pass
        st["quota"] = q
    st.setdefault("pending", [])
    return q

def _quota_remaining(st):
    return QUOTA_LIMIT - int(_quota(st).get("sent_in_window") or 0)

def _pending_prune(st, now):
    kept = []
    for item in st.get("pending") or []:
        ttl = PENDING_TTL_SEC.get(item.get("priority", "normal"), 86400)
        if now - float(item.get("ts") or 0) <= ttl:
            kept.append(item)
    st["pending"] = kept
    return kept

def _pending_add_locked(st, item, now):
    """Queue deferred proactive content (caller holds the lock).
    Dedupes identical items; caps the queue dropping oldest low
    priority first so important notices survive."""
    _pending_prune(st, now)
    item = dict(item); item.setdefault("ts", now)
    item.setdefault("priority", "normal")
    key = (item.get("kind", "text"), item.get("text", ""),
           item.get("file", ""))
    for old in st["pending"]:
        if (old.get("kind", "text"), old.get("text", ""),
                old.get("file", "")) == key:
            return len(st["pending"])
    st["pending"].append(item)
    while len(st["pending"]) > PENDING_CAP:
        lows = [i for i, p in enumerate(st["pending"])
                if p.get("priority") == "low"]
        st["pending"].pop(lows[0] if lows else 0)
    return len(st["pending"])

def quota_count(n=1):
    """Count n successfully sent outbound bubbles (any path)."""
    fd = _rl_lock()
    try:
        st = _rl_load(); q = _quota(st)
        q["sent_in_window"] = int(q.get("sent_in_window") or 0) + n
        q["total_counted"] = int(q.get("total_counted") or 0) + n
        _rl_save(st)
    finally:
        os.close(fd)

def quota_on_inbound(ts=None):
    """User sent a message: quota resets and any throttle cooldown
    clears (ret=-2 was quota exhaustion; a fresh inbound is the
    documented reset). Returns pending count awaiting flush."""
    ts = ts or time.time()
    fd = _rl_lock()
    try:
        st = _rl_load(); q = _quota(st)
        q.update({"sent_in_window": 0, "window_started_at": ts,
                  "last_inbound_at": ts})
        if st.get("phase") not in (None, "normal"):
            log(f"ratelimit: inbound reset clears phase={st.get('phase')}")
        st.update({"phase": "normal", "level": 0})
        pending = _pending_prune(st, ts)
        _rl_save(st)
        return len(pending)
    finally:
        os.close(fd)

def quota_block_reason(priority, now=None):
    """Why a proactive attempt must defer, or None to proceed."""
    now = now or time.time()
    fd = _rl_lock()
    try:
        st = _rl_load(); q = _quota(st)
        remaining = _quota_remaining(st)
        last_in = q.get("last_inbound_at")
        context_age = now - float(last_in) if last_in else None
        if priority == "low" and context_age is not None \
                and context_age > QUOTA_CONTEXT_SEC:
            return (f"context_expired age_sec={int(context_age)} "
                    f"remaining={remaining}")
        if priority == "low" and remaining <= QUOTA_RESERVE:
            return f"quota_low remaining={remaining} reserve={QUOTA_RESERVE}"
        if priority == "normal" and remaining <= 1:
            return f"quota_low remaining={remaining} reserve=1"
        if remaining <= 0:
            return f"quota_exhausted remaining={remaining}"
        return None
    finally:
        os.close(fd)

def proactive_gate(priority, pending_item):
    """Gate one proactive attempt: quota first (so a deferred round
    never consumes the single cooldown probe), then cooldown.
    Blocked content is queued as pending, never dropped.
    Returns 0 to proceed or an exit code when deferred."""
    reason = quota_block_reason(priority)
    if reason:
        fd = _rl_lock()
        try:
            st = _rl_load(); _quota(st)
            n = _pending_add_locked(st, pending_item, time.time())
            _rl_save(st)
        finally:
            os.close(fd)
        print(f"QUOTA_DEFERRED {reason} priority={priority} "
              f"pending={n}: queued, will flush merged (<=2 messages) "
              f"after the user's next message; replies unaffected")
        return QUOTA_EXIT_DEFERRED
    rc = rl_guard()
    if rc:
        fd = _rl_lock()
        try:
            st = _rl_load(); _quota(st)
            _pending_add_locked(st, pending_item, time.time())
            _rl_save(st)
        finally:
            os.close(fd)
    return rc

def _claim_pending():
    fd = _rl_lock()
    try:
        st = _rl_load(); _quota(st)
        items = _pending_prune(st, time.time())
        st["pending"] = []
        _rl_save(st)
        return items
    finally:
        os.close(fd)

def _requeue_pending(items):
    if not items:
        return
    fd = _rl_lock()
    try:
        st = _rl_load(); _quota(st)
        for item in items:
            _pending_add_locked(st, item, float(item.get("ts") or time.time()))
        _rl_save(st)
    finally:
        os.close(fd)

def flush_pending(acct, to_user_id, context_token, reason):
    """Deliver deferred proactive content: text items merged into
    at most 2 messages (round rule), media/voice items sent singly
    while quota allows. Anything unsent goes back to pending."""
    items = _claim_pending()
    if not items:
        return 0
    items.sort(key=lambda p: (-PRIORITY_RANK.get(p.get("priority", "normal"), 1),
                              float(p.get("ts") or 0)))
    texts = [p for p in items if p.get("kind", "text") == "text"]
    others = [p for p in items if p.get("kind", "text") != "text"]
    sent = 0
    # Merge texts into <=2 bubbles of <=CHUNK_SIZE chars each,
    # highest priority first; overflow stays pending.
    bubbles, cur, used = [], "", []
    for p in texts:
        piece = (p.get("text") or "").strip()
        if not piece:
            continue
        if len(piece) > CHUNK_SIZE:
            piece = piece[:CHUNK_SIZE - 1] + "…"
        if cur and len(cur) + 2 + len(piece) > CHUNK_SIZE:
            bubbles.append(cur); cur = ""
            if len(bubbles) == 2:
                break
        cur = f"{cur}\n\n{piece}" if cur else piece
        used.append(p)
    if cur and len(bubbles) < 2:
        bubbles.append(cur)
    leftover = [p for p in texts if p not in used]
    for i, bubble in enumerate(bubbles):
        resp = send_text(acct, to_user_id, context_token, bubble,
                         timeout=15)
        if resp.get("ret") not in (None, 0):
            rl_record(resp)
            _requeue_pending(leftover + others)
            log(f"pending flush ({reason}) stopped ret={resp.get('ret')}")
            return sent
        sent += 1
    for p in others:
        if quota_block_reason(p.get("priority", "normal")):
            leftover.append(p); continue
        try:
            if p.get("kind") == "media":
                resp = send_media_item(acct, to_user_id, context_token,
                                       p.get("file", ""),
                                       p.get("text", ""))
            elif p.get("kind") == "voice":
                resp = send_voice_item(acct, to_user_id, context_token,
                                       p.get("text", ""))
            else:
                resp = send_voice_file_item(acct, to_user_id,
                                            context_token,
                                            p.get("text", ""))
        except Exception as e:
            log(f"pending flush ({reason}) {p.get('kind')} failed: "
                f"{type(e).__name__}")
            leftover.append(p); continue
        if resp.get("ret") not in (None, 0):
            rl_record(resp); leftover.append(p)
        else:
            sent += 1
    _requeue_pending(leftover)
    if sent:
        log(f"pending flush ({reason}): sent={sent} "
            f"leftover={len(leftover)}")
    return sent

def maybe_flush_pending(acct, to_user_id, context_token, reason):
    """After a successful proactive push, flush pending only when
    quota is comfortably above the reserve, so the flush itself
    never eats the last reserved messages."""
    fd = _rl_lock()
    try:
        st = _rl_load(); _quota(st)
        has = bool(_pending_prune(st, time.time()))
        remaining = _quota_remaining(st)
        _rl_save(st)
    finally:
        os.close(fd)
    if has and remaining > QUOTA_RESERVE + 1:
        return flush_pending(acct, to_user_id, context_token, reason)
    return 0

def rl_guard():
    """Gate one proactive attempt. Returns 0 to proceed, or
    RL_EXIT_COOLDOWN when skipped (message already printed)."""
    fd = _rl_lock()
    try:
        st = _rl_load(); now = time.time(); phase = st.get("phase", "normal")
        if phase == "cooldown" and now < float(st.get("cooldown_until") or 0):
            st["total_skipped"] = int(st.get("total_skipped") or 0) + 1
            _rl_save(st)
            until = datetime.fromtimestamp(st["cooldown_until"], timezone.utc).isoformat()
            print(f"RATELIMIT_COOLDOWN until={until} "
                  f"remaining_sec={int(st['cooldown_until'] - now)} "
                  f"level={st.get('level', 0)}: proactive push skipped, "
                  f"replies unaffected")
            return RL_EXIT_COOLDOWN
        if phase == "cooldown":  # expired: this attempt is the probe
            st["phase"] = "probe"; st["probe_started_at"] = now
            _rl_save(st)
            print("RATELIMIT_PROBE: cooldown expired, one probe push allowed")
            return 0
        if phase in ("probe", "probation_probe") and \
                now - float(st.get("probe_started_at") or 0) < 180:
            print("RATELIMIT_COOLDOWN probe already in flight: skipped")
            return RL_EXIT_COOLDOWN
        if phase == "probation" and now < float(st.get("next_allowed_at") or 0):
            st["total_skipped"] = int(st.get("total_skipped") or 0) + 1
            _rl_save(st)
            print(f"RATELIMIT_COOLDOWN probation "
                  f"remaining_sec={int(st['next_allowed_at'] - now)}: "
                  f"proactive push skipped, replies unaffected")
            return RL_EXIT_COOLDOWN
        if phase == "probation":
            st["phase"] = "probation_probe"; st["probe_started_at"] = now
            _rl_save(st)
        return 0
    finally:
        os.close(fd)

def rl_record(resp):
    """Record the outcome of a proactive attempt."""
    ret = (resp or {}).get("ret")
    fd = _rl_lock()
    try:
        st = _rl_load(); now = time.time(); phase = st.get("phase", "normal")
        if ret == -2:
            level = int(st.get("level") or 0) + 1
            dur = min(RL_BASE_SEC * (2 ** (level - 1)), RL_CAP_SEC)
            st.update({"phase": "cooldown", "level": level,
                       "limited_at": now, "cooldown_until": now + dur,
                       "total_limited": int(st.get("total_limited") or 0) + 1})
            # ret=-2 with a fresh context window means the ~10-send
            # quota is exhausted: mark it so later rounds defer
            # locally instead of probing. With an expired context
            # the cause may be the window, not quota, so only the
            # cooldown applies. Either way a user inbound resets.
            q = _quota(st)
            last_in = q.get("last_inbound_at")
            if last_in and now - float(last_in) <= QUOTA_CONTEXT_SEC:
                q["sent_in_window"] = max(
                    int(q.get("sent_in_window") or 0), QUOTA_LIMIT)
            _rl_save(st)
            log(f"ratelimit: ret=-2, cooldown {int(dur)}s level={level}")
        elif ret in (None, 0):
            st["last_push_ok_at"] = now
            if phase == "probe":
                st.update({"phase": "probation", "recovered_at": now,
                           "next_allowed_at": now + RL_PROBATION_SEC})
                log("ratelimit: probe ok, probation "
                    f"{int(RL_PROBATION_SEC)}s before next proactive push")
            elif phase == "probation_probe":
                st.update({"phase": "normal", "level": 0,
                           "recovered_at": now})
                log("ratelimit: probation ok, normal rhythm restored")
            _rl_save(st)
        elif phase in ("probe", "probation_probe"):
            # Non-throttle failure: do not extend cooldown, allow the
            # next scheduled round to probe again.
            st["phase"] = "cooldown" if phase == "probe" else "probation"
            if phase == "probe":
                st["cooldown_until"] = now
            _rl_save(st)
    finally:
        os.close(fd)

def ratelimit_status():
    st = _rl_load(); now = time.time()
    out = dict(st)
    q = _quota(st)
    out["quota"] = dict(q)
    out["quota_limit"] = QUOTA_LIMIT
    out["quota_remaining"] = _quota_remaining(st)
    out["quota_reserve"] = QUOTA_RESERVE
    last_in = q.get("last_inbound_at")
    out["context_age_sec"] = int(now - float(last_in)) if last_in else None
    out["pending_count"] = len(_pending_prune(st, now))
    out.pop("pending", None)  # content stays out of status output
    out["cooldown_remaining_sec"] = max(
        0, int(float(st.get("cooldown_until") or 0) - now)) \
        if st.get("phase") == "cooldown" else 0
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0

def ratelimit_reset():
    fd = _rl_lock()
    try:
        st = _rl_load(); q = _quota(st)
        q["sent_in_window"] = 0
        st.update({"phase": "normal", "level": 0})
        _rl_save(st)  # pending content is kept, not dropped
    finally:
        os.close(fd)
    print("ratelimit state reset to normal (pending kept)")
    return 0

def _account_candidates():
    """Bound account ids, newest binding first.

    Rebinding ClawBot creates a NEW account record and invalidates the
    old token, but accounts.json order is not guaranteed to put the
    new one first (2026-12-23 incident: bridge kept reading ids[0],
    the stale account, and crash-looped on errcode -14). The account
    file's mtime is the binding time, so newest file wins.
    """
    ids = json.load(open(os.path.join(ACCOUNTS_DIR, "accounts.json"), encoding="utf-8"))
    def mtime(account_id):
        try:
            return os.path.getmtime(os.path.join(
                ACCOUNTS_DIR, "accounts", f"{account_id}.json"))
        except OSError:
            return 0
    return sorted(ids, key=mtime, reverse=True)

def _read_account(account_id):
    data = json.load(open(os.path.join(
        ACCOUNTS_DIR, "accounts", f"{account_id}.json"), encoding="utf-8"))
    return {
        "account_id": account_id,
        "token": data.get("token", ""),
        "base_url": (data.get("baseUrl") or "https://ilinkai.weixin.qq.com").rstrip("/"),
        "user_id": data.get("userId", ""),
    }

def load_account(exclude=()):
    """Newest bound account (skipping excluded ids) with a token."""
    for account_id in _account_candidates():
        if account_id in exclude:
            continue
        try:
            acct = _read_account(account_id)
        except Exception:
            continue
        if acct["token"]:
            return acct
    raise SystemExit("no bound WeChat account; user must rebind ClawBot")

def client_version():
    p = [int(x) for x in PLUGIN_VERSION.split(".")]
    return str(((p[0] & 0xFF) << 16) | ((p[1] & 0xFF) << 8) | (p[2] & 0xFF))

def api_post(acct, endpoint, body, timeout=15):
    body = dict(body)
    body["base_info"] = {"channel_version": PLUGIN_VERSION, "bot_agent": "Muse/1.0"}
    headers = {
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "X-WECHAT-UIN": base64.b64encode(str(random.getrandbits(32)).encode()).decode(),
        "iLink-App-Id": "bot",
        "iLink-App-ClientVersion": client_version(),
    }
    if acct["token"]:
        headers["Authorization"] = f"Bearer {acct['token']}"
    req = urllib.request.Request(
        f"{acct['base_url']}/{endpoint}",
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))

def extract_text(msg):
    parts = []
    for item in msg.get("item_list") or []:
        t = item.get("type")
        if t == 1 and (item.get("text_item") or {}).get("text") is not None:
            parts.append(str(item["text_item"]["text"]))
        elif t == 3 and (item.get("voice_item") or {}).get("text"):
            parts.append("[语音转文字] " + str(item["voice_item"]["text"]))
        elif t == 2:
            parts.append("[图片]")
        elif t == 4:
            fn = (item.get("file_item") or {}).get("file_name") or ""
            parts.append(f"[文件：{fn}]" if fn else "[文件]")
        elif t == 5:
            parts.append("[视频]")
    return "\n".join(p for p in parts if p)

PROCESSED_IDS = os.path.join(BRIDGE_DIR, "processed_ids.jsonl")

def _processed_id_set():
    # Append-only processed markers pushed back from the Muse side in
    # Altare-primary mode (replies mark only the local queue). Without
    # this the remote queue stays "pending" forever: health always
    # reports backlog, typing refresh loops, watchdog restarts.
    ids = set()
    try:
        for line in open(PROCESSED_IDS, encoding="utf-8"):
            line = line.strip()
            if line:
                ids.add(line)
    except OSError:
        pass
    return ids

def queue_entries():
    out = []
    if os.path.exists(QUEUE):
        for line in open(QUEUE, encoding="utf-8"):
            line = line.strip()
            if line:
                try: out.append(json.loads(line))
                except Exception: pass
    done = _processed_id_set()
    if done:
        for e in out:
            if str(e.get("id")) in done:
                e["processed"] = True
    return out

# ---- Quote cache (merged round 2) ----
# When the user quotes a message, ref_msg carries only the quoted
# message's id (or id + partial_text fragment), never the original.
# Cache id -> {text, kind, from, at, media_path?} for inbound user
# messages, bot echoes, and confirmed sends, so a quote can be
# restored. Best-effort: a lost/corrupt cache only costs one quote
# resolution, never a duplicate send, so it degrades to empty.
def _load_quote_cache():
    try:
        data = json.load(open(QUOTE_CACHE, encoding="utf-8"))
    except Exception:
        return {"by_id": {}, "by_svr": {}}
    if not isinstance(data, dict):
        return {"by_id": {}, "by_svr": {}}
    return {"by_id": data.get("by_id") if isinstance(data.get("by_id"), dict) else {},
            "by_svr": data.get("by_svr") if isinstance(data.get("by_svr"), dict) else {}}

def quote_cache_upsert(entries, svr_map=None):
    if not entries and not svr_map:
        return
    try:
        fd = os.open(QUOTE_CACHE + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            cache = _load_quote_cache()
            cache["by_id"].update(entries)
            if svr_map:
                cache["by_svr"].update(svr_map)
            now = int(time.time())
            by_id = cache["by_id"]
            for mid in [m for m, e in by_id.items()
                        if now - int(e.get("at", 0) or 0) > QUOTE_CACHE_TTL]:
                del by_id[mid]
            if len(by_id) > QUOTE_CACHE_CAP:
                ordered = sorted(by_id.items(),
                                 key=lambda kv: kv[1].get("at", 0))
                for mid, _ in ordered[:len(by_id) - QUOTE_CACHE_CAP]:
                    del by_id[mid]
            cache["by_svr"] = {s: m for s, m in cache["by_svr"].items()
                               if m in by_id}
            atomic_write(QUOTE_CACHE,
                         json.dumps(cache, ensure_ascii=False))
            os.chmod(QUOTE_CACHE, 0o600)
        finally:
            os.close(fd)
    except Exception as e:
        log(f"quote cache upsert failed: {type(e).__name__}")

def resolve_quote(msg):
    """(quoted_text, quoted_media_path) for any ref_msg in msg."""
    for item in msg.get("item_list") or []:
        ref = item.get("ref_msg")
        if not isinstance(ref, dict) or not ref:
            continue
        cache = _load_quote_cache()
        ref_item = ref.get("message_item") or {}
        target = ref_item.get("msg_id") or ref.get("msg_id")
        svr_map = {}
        if ref.get("svr_id") and target:
            svr_map[str(ref["svr_id"])] = str(target)
        if not target and ref.get("svr_id"):
            target = cache["by_svr"].get(str(ref["svr_id"]))
        entry = cache["by_id"].get(str(target)) if target else None
        if svr_map:
            quote_cache_upsert({}, svr_map)
        if entry:
            return entry.get("text", ""), entry.get("media_path", "")
        partial = ref.get("partial_text") or {}
        frag = "".join(str(partial.get(k) or "")
                       for k in ("start", "end")).strip()
        title = str(ref.get("title") or "").strip()
        return (frag or title), ""
    return "", ""

def note_unknown_sender(sender):
    """Record a non-bound sender id + count for manual approval
    (e.g. the user's second WeChat account). Id only, no content;
    the message itself is still ignored, never queued."""
    try:
        try:
            data = json.load(open(UNKNOWN_SENDERS, encoding="utf-8"))
            if not isinstance(data, dict):
                data = {}
        except Exception:
            data = {}
        rec = data.get(sender) or {"count": 0, "first_seen": now_iso()}
        rec["count"] = int(rec.get("count", 0)) + 1
        rec["last_seen"] = now_iso()
        data[sender] = rec
        atomic_write(UNKNOWN_SENDERS,
                     json.dumps(data, ensure_ascii=False, indent=1))
        os.chmod(UNKNOWN_SENDERS, 0o600)
    except Exception:
        pass

def validate_send_text(text):
    """Refuse empty or flag-like bodies (their 2026-10-27 incident:
    a worker's '--key' slid into the body position and was sent)."""
    if text is None or not str(text).strip():
        return "SEND_TEXT_EMPTY"
    if str(text).strip().startswith("--"):
        return "SEND_TEXT_LOOKS_LIKE_FLAG"
    return None

def newer_pending(entries, mid):
    """Unprocessed entries queued after mid (burst re-check)."""
    idx = next((i for i, e in enumerate(entries)
                if str(e["id"]) == str(mid)), None)
    if idx is None:
        return []
    return [e for e in entries[idx + 1:] if not e.get("processed")]

def chunk_text(text, size=CHUNK_SIZE):
    """Split >size text on paragraph boundaries (hard-split long paras)."""
    if len(text) <= size:
        return [text]
    chunks, cur = [], ""
    for para in text.split("\n"):
        if cur and len(cur) + len(para) + 1 > size:
            chunks.append(cur); cur = ""
        while len(para) > size:
            chunks.append(para[:size]); para = para[size:]
        cur = f"{cur}\n{para}" if cur else para
    if cur:
        chunks.append(cur)
    return chunks

def _send_text_one(acct, to_user_id, context_token, text, timeout=15):
    body = {"msg": {
        "from_user_id": "", "to_user_id": to_user_id,
        "client_id": f"muse-bridge-{uuid.uuid4()}",
        "message_type": 2, "message_state": 2,
        "item_list": [{"type": 1, "text_item": {"text": text}}],
        "context_token": context_token or None,
    }}
    # Retry transient connection drops (RemoteDisconnected seen
    # repeatedly 2026-12-11/12) so a story does not stop half-sent.
    last = None
    for attempt in range(4):
        try:
            return api_post(acct, "ilink/bot/sendmessage", body, timeout=timeout)
        except Exception as e:
            last = e; time.sleep(2 + attempt * 2)
    raise last

def send_text(acct, to_user_id, context_token, text, timeout=15):
    """Send text, chunking anything over CHUNK_SIZE chars.

    Chunks are spaced ~1.5s so a long reply does not burst into the
    gateway's consecutive-send limit. Returns the last chunk's response;
    stops and returns early if a chunk is rejected (ret != 0), so the
    caller does not mark the message processed on a partial send.
    """
    resp = {"ret": 0}
    for i, chunk in enumerate(chunk_text(text)):
        if i:
            time.sleep(1.5)
        resp = _send_text_one(acct, to_user_id, context_token, chunk,
                              timeout=timeout)
        if resp.get("ret") not in (None, 0):
            log(f"send chunk {i + 1} rejected ret={resp.get('ret')}")
            return resp
        quota_count(1)  # every bubble counts against the ~10 quota
    return resp

# ---- Typing indicator (merged 2026-12-12) ----
# getconfig (ilink_user_id + context_token) -> typing_ticket, then
# sendtyping status 1=start / 2=stop. Best-effort only: a typing
# failure must never block queueing or a real reply.
_typing_tickets = {}

def send_typing_indicator(acct, to_user_id, context_token, start):
    if not TYPING_ENABLED or not context_token:
        return False
    for attempt in range(2):
        try:
            cached = _typing_tickets.get(to_user_id)
            # Ticket cache with 9-minute expiry (round-2 merge).
            ticket = cached[0] if cached and \
                time.time() - cached[1] < 540 else ""
            if not ticket:
                cfg = api_post(acct, "ilink/bot/getconfig", {
                    "ilink_user_id": to_user_id,
                    "context_token": context_token,
                }, timeout=10)
                ticket = cfg.get("typing_ticket") or ""
                if ticket:
                    _typing_tickets[to_user_id] = (ticket, time.time())
            if not ticket:
                return False
            api_post(acct, "ilink/bot/sendtyping", {
                "ilink_user_id": to_user_id,
                "typing_ticket": ticket,
                "status": 1 if start else 2,
            }, timeout=10)
            return True
        except Exception as e:
            _typing_tickets.pop(to_user_id, None)
            if attempt == 0:
                time.sleep(1)
            else:
                log(f"typing {'start' if start else 'stop'} failed: {type(e).__name__}")
    return False

def maybe_typing(acct, entry, start=True):
    """Fire-and-forget typing start when a message is queued."""
    if not TYPING_ENABLED:
        return
    def _send():
        if send_typing_indicator(acct, entry["from_user_id"],
                                 entry.get("context_token", ""), start):
            log(f"typing {'start' if start else 'stop'} sent for id={entry['id']}")
    threading.Thread(target=_send, daemon=True).start()

def maybe_ack(acct, entry, st):
    """Fire-and-forget instant ack; never blocks queueing or marks processed.
    The ack is an outbound message_type=2, so serve()'s echo filter and the
    bound-sender filter both ignore it if it comes back via getupdates."""
    if not ACK_ENABLED:
        return False
    now = time.time()
    if now - float(st.get("last_ack_at") or 0) < ACK_INTERVAL:
        return False
    st["last_ack_at"] = now  # claim slot before threading to enforce throttle
    if ACK_TEXT:
        ack_text = ACK_TEXT
    else:
        choices = [t for t in ACK_TEXTS if t != st.get("last_ack_text")] or ACK_TEXTS
        ack_text = random.choice(choices)
        st["last_ack_text"] = ack_text
    def _send():
        try:
            resp = send_text(acct, entry["from_user_id"],
                             entry.get("context_token", ""), ack_text, timeout=5)
            if resp.get("ret") in (None, 0):
                log(f"ack sent for id={entry['id']}")
            else:
                log(f"ack failed ret={resp.get('ret')}")
        except Exception as e:
            log(f"ack failed: {type(e).__name__}")
    threading.Thread(target=_send, daemon=True).start()
    return True

def sd_notify(msg):
    addr = os.environ.get("NOTIFY_SOCKET")
    if not addr:
        return
    try:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        s.sendto(msg.encode(), "\0" + addr[1:] if addr.startswith("@") else addr)
        s.close()
    except OSError:
        pass

def serve():
    # Single-instance lock (round-2 merge): two consumers polling the
    # same account steal each other's messages (2026-12-11 incident).
    # First serve wins; a second one exits quietly instead of fighting.
    lock_fd = os.open(SERVE_LOCK, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("another serve instance holds the lock; exiting")
        return 0
    acct = load_account()
    st = load_state()
    if st.get("account_id") not in (None, acct["account_id"]):
        # Cursor belongs to the previous binding; replaying it against
        # the new account loses/duplicates messages. Start fresh.
        log(f"account changed {st.get('account_id')} -> {acct['account_id']}; resetting cursor")
        st["get_updates_buf"] = ""
    if not st.get("get_updates_buf"):
        # Seed cursor from plugin's saved sync buf so already-consumed
        # messages are not replayed.
        sync = os.path.join(ACCOUNTS_DIR, "accounts", f"{acct['account_id']}.sync.json")
        try:
            st["get_updates_buf"] = json.load(open(sync, encoding="utf-8")).get("get_updates_buf", "")
        except Exception:
            st["get_updates_buf"] = ""
    st.setdefault("seen_ids", [])
    st["status"] = "starting"; st["account_id"] = acct["account_id"]
    save_state(st)
    atomic_write(PIDFILE, str(os.getpid()))

    stopping = {"flag": False}
    def on_signal(signum, frame):
        stopping["flag"] = True
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    try:
        api_post(acct, "ilink/bot/msg/notifystart", {}, timeout=10)
        log("notifystart ok")
    except Exception as e:
        log(f"notifystart failed: {type(e).__name__}")
    # Match the official plugin exactly: notifystart once on startup,
    # notifystop only on shutdown, NO periodic session renewal.
    # Periodic notifystop->notifystart (then notifystart-only) every
    # 3 minutes correlated with silent inbound loss on 2026-12-12
    # evening: refresh ok 19:41 CST, user message 19:42 never arrived
    # while getupdates kept returning msgs=0. Each notifystart appears
    # to reset the server-side session/channel binding. Renewal stays
    # available via WECHAT_BRIDGE_REFRESH_SEC>0 for experiments, but
    # defaults OFF.
    refresh_sec = int(os.environ.get("WECHAT_BRIDGE_REFRESH_SEC", "0"))
    last_refresh = time.time()
    last_typing_refresh = 0.0
    st["session_refresh_sec"] = refresh_sec
    st["last_session_refresh"] = now_iso(); save_state(st)

    sd_notify("READY=1")
    failures = 0
    # Accounts that already returned errcode -14 in this run; never
    # switch back to them (avoids ping-pong between two stale tokens).
    stale_accounts = set()
    last_account_check = time.time()

    def switch_account(new_acct, reason):
        nonlocal acct
        log(f"switching account {acct['account_id']} -> "
            f"{new_acct['account_id']} ({reason})")
        acct = new_acct
        st["get_updates_buf"] = ""
        sync = os.path.join(ACCOUNTS_DIR, "accounts",
                            f"{acct['account_id']}.sync.json")
        try:
            st["get_updates_buf"] = json.load(
                open(sync, encoding="utf-8")).get("get_updates_buf", "")
        except Exception:
            pass
        st["account_id"] = acct["account_id"]
        st["status"] = "starting"
        save_state(st)
        try:
            api_post(acct, "ilink/bot/msg/notifystart", {}, timeout=10)
            log("notifystart ok (after account switch)")
        except Exception as e:
            log(f"notifystart failed after switch: {type(e).__name__}")
    # Follow the official plugin: server-directed long-poll timeout
    # (resp.longpolling_timeout_ms), default 35s. Client-side timeout
    # is a normal empty poll, not a failure.
    next_timeout = 15
    log(f"serve started account={acct['account_id']}")
    while not stopping["flag"]:
        # Rebind while running: a newer account record appearing on
        # disk wins immediately, without waiting for the old token to
        # go stale. Checked at most every 10s (one stat per account).
        if time.time() - last_account_check >= 10:
            last_account_check = time.time()
            try:
                newest = load_account(exclude=stale_accounts)
            except SystemExit:
                newest = None
            if newest and newest["account_id"] != acct["account_id"]:
                switch_account(newest, "newer binding detected")
        if refresh_sec > 0 and time.time() - last_refresh >= refresh_sec:
            last_refresh = time.time()
            try:
                api_post(acct, "ilink/bot/msg/notifystart", {}, timeout=10)
                st["last_session_refresh"] = now_iso()
                st.pop("last_session_refresh_error", None)
                log("session refresh ok")
            except Exception as e:
                st["last_session_refresh_error"] = type(e).__name__
                log(f"session refresh failed: {type(e).__name__}")
            save_state(st)
        poll_started = time.time()
        try:
            resp = api_post(acct, "ilink/bot/getupdates",
                            {"get_updates_buf": st.get("get_updates_buf", "")},
                            timeout=next_timeout + 10)
        except Exception as e:
            if "timed out" in str(e).lower() or type(e).__name__ in ("TimeoutError", "timeout"):
                st["status"] = "polling"; st["last_poll_ok"] = now_iso(); save_state(st)
                continue
            failures += 1
            log(f"getupdates error ({failures}): {type(e).__name__}: {e}")
            st["status"] = "error"; st["last_error"] = f"{type(e).__name__}"; save_state(st)
            # Fast reconnect: proxy drops long-polls often; a 30s backoff
            # (official plugin style) leaves messages unreceived.
            time.sleep(1)
            if failures >= 10: failures = 0
            continue
        ret, errcode = resp.get("ret"), resp.get("errcode")
        if (ret not in (None, 0)) or (errcode not in (None, 0)):
            if ret == STALE_TOKEN_ERRCODE or errcode == STALE_TOKEN_ERRCODE:
                # Token stale: if another bound account exists (e.g.
                # user just rebound), switch to the newest remaining
                # one instead of dying. Only give up when every bound
                # account is stale.
                stale_accounts.add(acct["account_id"])
                try:
                    nxt = load_account(exclude=stale_accounts)
                except SystemExit:
                    nxt = None
                if nxt is not None:
                    switch_account(nxt, "errcode -14 on previous account")
                    failures = 0
                    continue
                log("AUTH STALE (errcode -14): bot token expired, user must rebind ClawBot")
                st["status"] = "auth_stale"; save_state(st)
                return 3
            failures += 1
            log(f"getupdates api error ret={ret} errcode={errcode} errmsg={resp.get('errmsg','')} ({failures})")
            # Fast reconnect: proxy drops long-polls often; a 30s backoff
            # (official plugin style) leaves messages unreceived.
            time.sleep(1)
            if failures >= 10: failures = 0
            continue
        failures = 0
        if resp.get("longpolling_timeout_ms"):
            # Cap default 15s: the local egress proxy kills longer idle
            # long-polls (RemoteDisconnected). On a direct connection
            # (Altare) set WECHAT_BRIDGE_POLL_CAP_SEC=35 to follow the
            # server-directed timeout like the official plugin.
            cap = float(os.environ.get("WECHAT_BRIDGE_POLL_CAP_SEC", "15"))
            next_timeout = min(cap, max(5, int(resp["longpolling_timeout_ms"]) / 1000))
        msgs = resp.get("msgs") or []
        if msgs:
            st["last_inbound_at"] = now_iso()
        sd_notify("WATCHDOG=1")
        log(f"poll ok msgs={len(msgs)} took={time.time()-poll_started:.1f}s next_timeout={next_timeout:.0f}s")
        st["status"] = "polling"; st["last_poll_ok"] = now_iso()
        # Also seed from the queue itself: after an Altare->local
        # fallback the local state may not know ids the remote bridge
        # already queued/replied to, and the server replays them.
        # Without this, old messages get queued (and answered) again.
        seen = set(st["seen_ids"]) | {str(e.get("id")) for e in queue_entries()}
        for msg in resp.get("msgs") or []:
            if msg.get("message_type") == 2:
                # Bot's own outbound echo: cache for quote restoration,
                # never queue.
                echo_text = extract_text(msg)
                if echo_text and msg.get("message_id"):
                    quote_cache_upsert({str(msg["message_id"]): {
                        "text": echo_text, "kind": "text", "from": "bot",
                        "at": int(time.time())}})
                continue
            sender = msg.get("from_user_id", "")
            if acct["user_id"] and sender != acct["user_id"]:
                log("ignored message from non-bound sender "
                    "(recorded in unknown_senders.json)")
                note_unknown_sender(sender)
                continue
            mid = str(msg.get("message_id") or msg.get("client_id") or uuid.uuid4())
            if mid in seen:
                continue
            text = extract_text(msg)
            if not text:
                continue
            # Download+decrypt inbound image/file/video before queueing
            # so the woken worker can actually see it (best-effort: a
            # failed download keeps the placeholder text, never loses
            # the message itself).
            media_paths = []
            try:
                media_paths = save_inbound_media(msg, mid)
            except Exception as e:
                log(f"inbound media save failed id={mid}: {type(e).__name__}")
            if media_paths:
                text = text + "\n" + "\n".join(
                    f"[媒体已保存：{p}]" for p in media_paths)
            # Quote restoration: prepend the quoted original so the
            # worker sees what the user is referring to.
            quoted_text, quoted_media = resolve_quote(msg)
            if quoted_text:
                text = f"[引用：{quoted_text}]\n{text}"
            if quoted_media and os.path.isfile(quoted_media) \
                    and quoted_media not in media_paths:
                media_paths.append(quoted_media)
                text += f"\n[引用媒体已保存：{quoted_media}]"
            # Cache this inbound message so it can be quoted later.
            cache_entry = {"text": extract_text(msg), "kind": "text",
                           "from": "user", "at": int(time.time())}
            if media_paths:
                cache_entry["media_path"] = media_paths[0]
            quote_cache_upsert({mid: cache_entry})
            entry = {"id": mid, "ts": now_iso(), "from_user_id": sender,
                     "context_token": msg.get("context_token", ""),
                     "text": text, "processed": False}
            if media_paths:
                entry["media_paths"] = media_paths
            # A fresh inbound resets the ~10-send quota and clears
            # any throttle cooldown; deferred proactive content is
            # flushed merged (<=2 messages) right behind this
            # message, before quota gets spent on new rounds.
            pending_n = quota_on_inbound()
            quick = quick_reply(text)
            if quick:
                try:
                    resp = send_text(acct, sender, entry["context_token"], quick, timeout=5)
                    if resp.get("ret") in (None, 0):
                        entry["processed"] = True
                        entry["replied_at"] = now_iso()
                        entry["quick_reply"] = True
                        log(f"quick reply sent for id={mid}")
                    else:
                        log(f"quick reply failed ret={resp.get('ret')}, queueing for Muse")
                        quick = None
                except Exception as e:
                    log(f"quick reply failed: {type(e).__name__}, queueing for Muse")
                    quick = None
            with open(QUEUE, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
                f.flush(); os.fsync(f.fileno())
            seen.add(mid)
            log(f"queued message id={mid} chars={len(text)} processed={entry['processed']}")
            if pending_n:
                def _flush(acct=acct, sender=sender,
                           token=entry.get("context_token", "")):
                    try:
                        flush_pending(acct, sender, token, "inbound")
                    except Exception as e:
                        log(f"pending flush failed: {type(e).__name__}")
                threading.Thread(target=_flush, daemon=True).start()
            if not entry["processed"]:
                # Native "对方正在输入…" while Muse composes the reply;
                # replaces the old canned ack (disabled by user rules).
                try:
                    maybe_typing(acct, entry, start=True)
                    last_typing_refresh = time.time()
                except Exception as e:
                    log(f"typing skipped: {type(e).__name__}")
                try:
                    maybe_ack(acct, entry, st)
                except Exception as e:
                    log(f"ack skipped: {type(e).__name__}")
        # Advance cursor only after messages are safely queued, so a
        # crash mid-batch replays instead of silently dropping them.
        if resp.get("get_updates_buf"):
            st["get_updates_buf"] = resp["get_updates_buf"]
        st["seen_ids"] = list(seen)[-500:]
        save_state(st)
        # Keep the typing indicator alive while a recent message is
        # still awaiting Muse's reply (it expires server-side);
        # stop refreshing after 5 minutes so a stuck message does not
        # show "typing" forever. The reply send stops it explicitly.
        if TYPING_ENABLED and time.time() - last_typing_refresh >= 12:
            try:
                pending = [e for e in queue_entries()
                           if not e.get("processed")]
                if pending:
                    latest = pending[-1]
                    age = time.time() - datetime.fromisoformat(
                        latest["ts"]).timestamp()
                    if age < 300:
                        maybe_typing(acct, latest, start=True)
                        last_typing_refresh = time.time()
            except Exception:
                pass
    try:
        api_post(acct, "ilink/bot/msg/notifystop", {}, timeout=10)
    except Exception:
        pass
    st["status"] = "stopped"; save_state(st)
    log("serve stopped")
    return 0

def send(mid, text, force=False):
    err = validate_send_text(text)
    if err:
        print(f"{err}: refusing to send empty or flag-like text")
        return 1
    acct = load_account()
    entries = queue_entries()
    entry = next((e for e in entries if str(e["id"]) == str(mid)), None)
    if entry is None:
        print(f"queue id not found: {mid}"); return 1
    if entry.get("processed"):
        print(f"already processed: {mid}"); return 0
    # Pre-send burst re-check (round-2 merge): if newer messages
    # arrived while the reply was being composed, do not send a
    # stale reply. Exit 3 tells the worker to merge them into one
    # reply addressed to the latest pending id.
    if not force:
        newer = newer_pending(entries, mid)
        if newer:
            print(f"NEWER_PENDING count={len(newer)} "
                  f"latest_id={newer[-1]['id']}: merge and resend "
                  f"to the latest id")
            return 3
    resp = send_text(acct, entry["from_user_id"],
                     entry.get("context_token", ""), text, timeout=15)
    if resp.get("ret") not in (None, 0):
        print(f"send failed ret={resp.get('ret')} errmsg={resp.get('errmsg','')}"); return 1
    entry["processed"] = True; entry["replied_at"] = now_iso()
    # Remember what we said so the next wake can avoid repeating it
    # (user complaint 2026-12-12: same question asked three times).
    entry["reply_text"] = text
    atomic_write(QUEUE, "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in entries))
    if resp.get("message_id"):
        quote_cache_upsert({str(resp["message_id"]): {
            "text": text, "kind": "text", "from": "bot",
            "at": int(time.time())}})
    send_typing_indicator(acct, entry["from_user_id"],
                          entry.get("context_token", ""), start=False)
    print(f"sent reply for id={mid} server_message_id={resp.get('message_id','')}")
    return 0

def push(text, with_context=False, priority="normal"):
    """Proactive message to the bound user.

    Send WITHOUT context_token by default: reusing one inbound
    context_token for many proactive messages exhausts its quota
    (~9 sends, then ret=-2 prepare failed, verified 2026-12-11).
    The official plugin also allows sending without context.
    Replies to a specific inbound message (send) still carry that
    message's token.

    with_context=True is a one-shot fallback for when a token-less
    push hits ret=-2 after ~9 successes (still happening hourly on
    2026-12-11 even without the token): retry that single message
    carrying the latest inbound context_token, which may draw on a
    separate quota. Never use it for a whole batch.
    """
    err = validate_send_text(text)
    if err:
        print(f"{err}: refusing to send empty or flag-like text")
        return 1
    if len(text) > CHUNK_SIZE:
        # Round rule: exactly 2 messages per round, all content
        # fused into those two. A longer text would chunk into
        # extra bubbles and burn quota, so refuse and let the
        # caller fuse/shorten instead of bursting.
        print(f"PROACTIVE_TOO_LONG chars={len(text)} max={CHUNK_SIZE}: "
              f"fuse into the round's 2 messages, each <= {CHUNK_SIZE} chars")
        return QUOTA_EXIT_TOO_LONG
    _rl = proactive_gate(priority, {"kind": "text", "text": text,
                                    "priority": priority})
    if _rl:
        return _rl
    acct = load_account()
    entries = [e for e in queue_entries() if e.get("from_user_id")]
    if not entries:
        print("no queue entry to identify the bound user"); return 1
    entry = entries[-1]
    token = entry.get("context_token", "") if with_context else ""
    resp = send_text(acct, entry["from_user_id"], token, text, timeout=15)
    if resp.get("ret") not in (None, 0):
        rl_record(resp)
        print(f"push failed ret={resp.get('ret')} errmsg={resp.get('errmsg','')}"); return 1
    # Anti-repeat ledger for proactive messages: hourly/daily pushes
    # must not reuse a topic, opening, or question already sent.
    try:
        with open(os.path.join(BRIDGE_DIR, "sent.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": now_iso(), "text": text},
                               ensure_ascii=False) + "\n")
    except OSError:
        pass
    if resp.get("message_id"):
        quote_cache_upsert({str(resp["message_id"]): {
            "text": text, "kind": "text", "from": "bot",
            "at": int(time.time())}})
    rl_record(resp)
    print(f"pushed server_message_id={resp.get('message_id','')}")
    maybe_flush_pending(acct, entry["from_user_id"], token, "after-push")
    return 0

# ---- Voice sending (added 2026-12-12, user asked Angel to send voice) ----
# Protocol from official plugin: getuploadurl (media_type VOICE=4) ->
# AES-128-ECB encrypt -> POST ciphertext to CDN -> sendmessage with
# item type 3 voice_item {media:{encrypt_query_param, aes_key, encrypt_type:1},
# encode_type:7 (mp3), sample_rate, playtime (ms), text}.
# NOTE aes_key quirk copied from plugin send.ts: base64 of the hex STRING.
CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"

def aes_ecb_encrypt(plaintext, key):
    p = subprocess.run(["openssl", "enc", "-aes-128-ecb", "-K", key.hex()],
                       input=plaintext, capture_output=True)
    if p.returncode != 0:
        raise RuntimeError("openssl aes failed")
    return p.stdout

def upload_media(acct, to_user_id, file_path, media_type):
    plaintext = open(file_path, "rb").read()
    rawsize = len(plaintext)
    filesize = ((rawsize + 1 + 15) // 16) * 16
    filekey = os.urandom(16).hex()
    aeskey = os.urandom(16)
    resp = api_post(acct, "ilink/bot/getuploadurl", {
        "filekey": filekey, "media_type": media_type, "to_user_id": to_user_id,
        "rawsize": rawsize, "rawfilemd5": hashlib.md5(plaintext).hexdigest(),
        "filesize": filesize, "no_need_thumb": True, "aeskey": aeskey.hex(),
    }, timeout=30)
    upload_url = (resp.get("upload_full_url") or "").strip()
    if not upload_url:
        param = resp.get("upload_param")
        if not param:
            raise RuntimeError(f"getuploadurl no url resp keys={list(resp)} ret={resp.get('ret')}")
        upload_url = (f"{CDN_BASE_URL}/upload?encrypted_query_param="
                      f"{urllib.parse.quote(param, safe='')}&filekey={filekey}")
    ciphertext = aes_ecb_encrypt(plaintext, aeskey)
    req = urllib.request.Request(upload_url, data=ciphertext, method="POST",
                                 headers={"Content-Type": "application/octet-stream"})
    with urllib.request.urlopen(req, timeout=300) as r:
        download_param = r.headers.get("x-encrypted-param")
        if r.status != 200 or not download_param:
            raise RuntimeError(f"cdn upload status={r.status} param={'yes' if download_param else 'no'}")
    return {"download_param": download_param, "aeskey_hex": aeskey.hex(),
            "file_size": rawsize, "cipher_size": filesize}

# ---- Inbound media download/decrypt (merged 2026-12-12) ----
# Adapted from Mango123-oss/WeChat-bridge wxcrypto.py/wxmedia.py (MIT),
# reimplemented on openssl (already used for encrypt above) so no new
# dependency is needed in this environment. The CDN aes_key comes in
# 4 shapes: 16 raw bytes / 32 hex chars / base64(16 bytes) /
# base64(32 hex chars); image_item.aeskey takes priority over
# media.aes_key, and video must use the encrypt_query_param URL
# (full_url data does not decrypt for video).

def _is_hex_bytes(b):
    return all((48 <= c <= 57) or (97 <= c <= 102) or (65 <= c <= 70)
               for c in b)

def parse_aes_key(s):
    if isinstance(s, str):
        s = s.encode("utf-8")
    if len(s) == 16:
        return bytes(s)
    if len(s) == 32 and _is_hex_bytes(s):
        return bytes.fromhex(s.decode("ascii"))
    for alt in (None, b"-_"):
        data = s.strip()
        pad = (-len(data)) % 4
        try:
            decoded = base64.b64decode(data + b"=" * pad, altchars=alt,
                                       validate=True)
        except Exception:
            continue
        if len(decoded) == 32 and _is_hex_bytes(decoded):
            return bytes.fromhex(decoded.decode("ascii"))
        if len(decoded) == 16:
            return decoded
    raise ValueError(f"aes_key format not recognised (len={len(s)})")

def sniff_ext(data):
    """Extension from magic bytes for the types WeChat media carries."""
    if data[:3] == b"\xff\xd8\xff": return "jpg"
    if data[:8] == b"\x89PNG\r\n\x1a\n": return "png"
    if data[:4] == b"GIF8": return "gif"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP": return "webp"
    if b"ftyp" in data[:32]: return "mp4"
    if data[:4] == b"PK\x03\x04": return "zip"
    if data[:4] == b"%PDF": return "pdf"
    if data[:3] == b"ID3": return "mp3"
    return ""

def aes_decrypt_openssl(ciphertext, key, mode="ecb", iv=None):
    """AES decrypt via openssl; PKCS7 unpad is openssl's default."""
    bits = len(key) * 8
    cmd = ["openssl", "enc", f"-aes-{bits}-{mode}", "-d", "-K", key.hex()]
    if iv is not None:
        cmd += ["-iv", iv.hex()]
    p = subprocess.run(cmd, input=ciphertext, capture_output=True)
    if p.returncode != 0 or not p.stdout:
        raise RuntimeError("openssl aes decrypt failed")
    return p.stdout

def decrypt_media_bytes(encrypted, media, aeskey_item):
    if sniff_ext(encrypted):
        return encrypted  # already plaintext
    candidates = []
    for raw in (aeskey_item, media.get("aes_key") or ""):
        if not raw:
            continue
        try:
            k = parse_aes_key(raw)
        except Exception:
            continue
        if k not in candidates:
            candidates.append(k)
    if not candidates:
        raise ValueError("no usable AES key in media/item")
    for key in candidates:
        try:
            return aes_decrypt_openssl(encrypted, key)
        except Exception:
            continue
    # Fallback variants (notably video): whichever combo yields a
    # recognisable file header wins.
    for raw in (aeskey_item, media.get("aes_key") or ""):
        if not raw:
            continue
        raw_b = raw.encode("utf-8") if isinstance(raw, str) else raw
        derivations = []
        for alt in (None, b"-_"):
            data = raw_b.strip()
            pad = (-len(data)) % 4
            try:
                dec = base64.b64decode(data + b"=" * pad, altchars=alt,
                                       validate=True)
            except Exception:
                continue
            if len(dec) == 32:
                derivations += [dec, dec[:16], hashlib.md5(dec).digest()]
        for kb in derivations:
            for mode, iv in (("ecb", None), ("cbc", b"\x00" * 16)):
                try:
                    plain = aes_decrypt_openssl(encrypted, kb, mode, iv)
                except Exception:
                    continue
                if sniff_ext(plain):
                    return plain
    raise ValueError("all decrypt strategies failed")

def extract_media_items(msg):
    """Image/file/video items of an inbound message (voice skipped:
    its transcript already flows through extract_text)."""
    out = []
    for item in msg.get("item_list") or []:
        t = item.get("type")
        if t not in (2, 4, 5):
            continue
        sub = (item.get("image_item") or item.get("video_item")
               or item.get("file_item") or {})
        media = sub.get("media") or {}
        if not media:
            continue
        out.append({"item_type": t,
                    "kind": {2: "image", 5: "video", 4: "file"}[t],
                    "media": media,
                    "aeskey": sub.get("aeskey") or "",
                    "file_name": sub.get("file_name") or ""})
    return out

def _http_get_range(url, start=0, timeout=60):
    """GET url resuming from byte offset start (round-2 merge).
    Returns (status, data, total_or_None, complete)."""
    headers = {"User-Agent": "Mozilla/5.0"}
    if start:
        headers["Range"] = f"bytes={start}-"
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        status = r.status
        total = None
        cr = r.headers.get("Content-Range")
        if cr and "/" in cr:
            try:
                total = int(cr.rsplit("/", 1)[1])
            except ValueError:
                pass
        if total is None:
            cl = r.headers.get("Content-Length")
            if cl:
                try:
                    total = int(cl) + (start if status == 206 else 0)
                except ValueError:
                    pass
        try:
            data = r.read(MAX_MEDIA_BYTES + 1)
            complete = True
        except http.client.IncompleteRead as e:
            data = e.partial or b""
            complete = False
        return status, data, total, complete

def download_with_resume(urls):
    """Download ciphertext with Range resume + backoff (4 attempts
    per source); weak links often die at 90% on a full re-download."""
    for url in urls:
        buf, total = b"", None
        for attempt in range(4):
            try:
                status, chunk, total, complete = _http_get_range(
                    url, start=len(buf), timeout=60)
            except Exception:
                time.sleep(2 * (attempt + 1))
                continue
            if total is not None and total > MAX_MEDIA_BYTES:
                return None
            buf = buf + chunk if status == 206 and buf else chunk
            if len(buf) > MAX_MEDIA_BYTES:
                return None
            if total is not None and len(buf) >= total:
                return buf
            if complete and buf:
                return buf
            time.sleep(2 * (attempt + 1))
        if buf and (total is None or len(buf) >= total):
            return buf
    return None

def save_inbound_media(msg, mid):
    """Download+decrypt inbound media to media/YYYYMMDD/ (0600).

    Best-effort per item; returns saved absolute paths. Raw messages
    and media keys are never written to disk or logs.
    """
    items = extract_media_items(msg)
    if not items:
        return []
    day = datetime.now().strftime("%Y%m%d")
    dest_dir = os.path.join(MEDIA_DIR, day)
    os.makedirs(dest_dir, exist_ok=True)
    paths = []
    for i, it in enumerate(items):
        media = it["media"]
        urls = []
        param = media.get("encrypt_query_param") or ""
        if param:
            urls.append(f"{CDN_BASE_URL}/download?encrypted_query_param="
                        + urllib.parse.quote(param, safe=""))
        if media.get("full_url"):
            urls.append(media["full_url"])
        encrypted = download_with_resume(urls)
        if not encrypted:
            log(f"media download failed kind={it['kind']}")
            continue
        try:
            plain = decrypt_media_bytes(encrypted, media, it["aeskey"])
        except Exception as e:
            log(f"media decrypt failed kind={it['kind']}: {e}")
            continue
        if it["kind"] == "file" and it["file_name"]:
            safe = re.sub(r"[/\\:\x00-\x1f]", "_",
                          os.path.basename(it["file_name"])).strip()
            fname = f"{mid}_{safe}" if safe else f"{mid}_file.bin"
        else:
            ext = sniff_ext(plain) or {"image": "jpg", "video": "mp4",
                                       "file": "bin"}[it["kind"]]
            fname = f"{mid}_{it['kind']}_{i}.{ext}"
        dest = os.path.join(dest_dir, fname)
        tmp = dest + ".tmp"
        with open(tmp, "wb") as f:
            f.write(plain)
        os.chmod(tmp, 0o600)
        os.replace(tmp, dest)
        paths.append(dest)
        log(f"media saved kind={it['kind']} bytes={len(plain)} path={dest}")
    return paths

# ---- Outbound media (merged 2026-12-12) ----
# getuploadurl media_type numbering differs from item types:
# upload IMAGE=1 VIDEO=2 FILE=3 VOICE=4; item IMAGE=2 FILE=4 VIDEO=5.
_UPLOAD_TYPE = {2: 1, 5: 2, 4: 3}

def media_item_type_from_path(path):
    ext = os.path.splitext(path)[1].lower()
    if ext in (".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp"):
        return 2
    if ext in (".mp4", ".mov", ".avi", ".mkv"):
        return 5
    return 4

def send_media_item(acct, to_user_id, context_token, file_path, caption=""):
    """Upload-then-send one image/video/file; caption goes first."""
    if not os.path.isfile(file_path):
        raise ValueError(f"media file not found: {file_path}")
    raw_size = os.path.getsize(file_path)
    if raw_size > MAX_MEDIA_BYTES:
        raise ValueError("media file over 100MB cap")
    item_type = media_item_type_from_path(file_path)
    up = upload_media(acct, to_user_id, file_path,
                      media_type=_UPLOAD_TYPE[item_type])
    ref = {"encrypt_query_param": up["download_param"],
           "aes_key": base64.b64encode(up["aeskey_hex"].encode()).decode(),
           "encrypt_type": 1}
    if item_type == 2:
        item = {"type": 2, "image_item": {"media": ref,
                                          "mid_size": up["cipher_size"]}}
    elif item_type == 5:
        item = {"type": 5, "video_item": {"media": ref,
                                          "video_size": up["cipher_size"]}}
    else:
        item = {"type": 4, "file_item": {
            "media": ref,
            "file_name": os.path.basename(file_path),
            "len": str(raw_size)}}
    if caption:
        resp = send_text(acct, to_user_id, context_token, caption,
                         timeout=15)
        if resp.get("ret") not in (None, 0):
            return resp
    body = {"msg": {
        "from_user_id": "", "to_user_id": to_user_id,
        "client_id": f"muse-bridge-{uuid.uuid4()}",
        "message_type": 2, "message_state": 2,
        "item_list": [item],
        "context_token": context_token or None,
    }}
    resp = api_post(acct, "ilink/bot/sendmessage", body, timeout=30)
    if resp.get("ret") in (None, 0):
        quota_count(1)
    return resp

def send_media(mid, file_path, caption="", force=False):
    if caption and validate_send_text(caption):
        print("SEND_TEXT_LOOKS_LIKE_FLAG: refusing flag-like caption")
        return 1
    acct = load_account()
    entries = queue_entries()
    entry = next((e for e in entries if str(e["id"]) == str(mid)), None)
    if entry is None:
        print(f"queue id not found: {mid}"); return 1
    if entry.get("processed"):
        print(f"already processed: {mid}"); return 0
    if not force:
        newer = newer_pending(entries, mid)
        if newer:
            print(f"NEWER_PENDING count={len(newer)} "
                  f"latest_id={newer[-1]['id']}: merge and resend "
                  f"to the latest id")
            return 3
    resp = send_media_item(acct, entry["from_user_id"],
                           entry.get("context_token", ""),
                           file_path, caption)
    if resp.get("ret") not in (None, 0):
        print(f"send-media failed ret={resp.get('ret')} "
              f"errmsg={resp.get('errmsg','')}"); return 1
    entry["processed"] = True; entry["replied_at"] = now_iso()
    entry["reply_text"] = (caption + " " if caption else "") + \
        f"[媒体：{os.path.basename(file_path)}]"
    atomic_write(QUEUE, "".join(json.dumps(e, ensure_ascii=False) + "\n"
                                for e in entries))
    send_typing_indicator(acct, entry["from_user_id"],
                          entry.get("context_token", ""), start=False)
    print(f"sent media reply for id={mid} "
          f"server_message_id={resp.get('message_id','')}")
    return 0

def push_media(file_path, caption="", with_context=False, priority="normal"):
    _rl = proactive_gate(priority, {"kind": "media", "file": file_path,
                                    "text": caption,
                                    "priority": priority})
    if _rl:
        return _rl
    acct = load_account()
    entries = [e for e in queue_entries() if e.get("from_user_id")]
    if not entries:
        print("no queue entry to identify the bound user"); return 1
    entry = entries[-1]
    token = entry.get("context_token", "") if with_context else ""
    resp = send_media_item(acct, entry["from_user_id"], token,
                           file_path, caption)
    if resp.get("ret") not in (None, 0):
        rl_record(resp)
        print(f"push-media failed ret={resp.get('ret')} "
              f"errmsg={resp.get('errmsg','')}"); return 1
    try:
        with open(os.path.join(BRIDGE_DIR, "sent.jsonl"), "a",
                  encoding="utf-8") as f:
            f.write(json.dumps(
                {"ts": now_iso(),
                 "text": (caption + " " if caption else "") +
                         f"[媒体：{os.path.basename(file_path)}]"},
                ensure_ascii=False) + "\n")
    except OSError:
        pass
    rl_record(resp)
    print(f"pushed media server_message_id={resp.get('message_id','')}")
    maybe_flush_pending(acct, entry["from_user_id"], token, "after-push")
    return 0

def synthesize_mp3(text):
    """Piper offline TTS -> Tencent SILK (silk_path, playtime_ms, 24000).

    WeChat only renders SILK voice bubbles (encode_type=6); an mp3
    voice_item (encode_type=7) is accepted by the API but silently
    dropped by the client (verified 2026-12-12, user never received it).
    """
    venv_py = os.path.join(BRIDGE_DIR, "tts-venv", "bin", "python")
    py = venv_py if os.path.exists(venv_py) else sys.executable
    fd, silk = tempfile.mkstemp(suffix=".silk", prefix="angel-voice-")
    os.close(fd)
    p = subprocess.run([py, os.path.join(BRIDGE_DIR, "tts.py"), silk],
                       input=text.encode("utf-8"), capture_output=True, timeout=120)
    if p.returncode != 0:
        raise RuntimeError(f"tts failed: {p.stderr.decode('utf-8', 'replace')[-300:]}")
    dur = subprocess.run([py, "-c",
                          "import pilk,sys; print(pilk.get_duration(sys.argv[1]))", silk],
                         capture_output=True, text=True)
    try:
        playtime_ms = int(float(dur.stdout.strip()))
    except ValueError:
        playtime_ms = max(1000, os.path.getsize(silk) // 3)
    return silk, playtime_ms, 24000

def send_voice_item(acct, to_user_id, context_token, text):
    mp3, playtime_ms, sample_rate = synthesize_mp3(text)
    try:
        up = upload_media(acct, to_user_id, mp3, media_type=4)  # VOICE
    finally:
        try: os.unlink(mp3)
        except OSError: pass
    body = {"msg": {
        "from_user_id": "", "to_user_id": to_user_id,
        "client_id": f"muse-bridge-{uuid.uuid4()}",
        "message_type": 2, "message_state": 2,
        "item_list": [{"type": 3, "voice_item": {
            "media": {"encrypt_query_param": up["download_param"],
                      "aes_key": base64.b64encode(up["aeskey_hex"].encode()).decode(),
                      "encrypt_type": 1},
            "encode_type": 6, "bits_per_sample": 16,
            "sample_rate": sample_rate, "playtime": playtime_ms,
        }}],
        "context_token": context_token or None,
    }}
    resp = api_post(acct, "ilink/bot/sendmessage", body, timeout=15)
    if resp.get("ret") in (None, 0):
        quota_count(1)
    return resp

def send_voice(mid, text):
    acct = load_account()
    entries = queue_entries()
    entry = next((e for e in entries if str(e["id"]) == str(mid)), None)
    if entry is None:
        print(f"queue id not found: {mid}"); return 1
    if entry.get("processed"):
        print(f"already processed: {mid}"); return 0
    resp = send_voice_item(acct, entry["from_user_id"],
                           entry.get("context_token", ""), text)
    if resp.get("ret") not in (None, 0):
        print(f"send-voice failed ret={resp.get('ret')} errmsg={resp.get('errmsg','')}"); return 1
    entry["processed"] = True; entry["replied_at"] = now_iso()
    entry["reply_text"] = "[语音] " + text
    atomic_write(QUEUE, "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in entries))
    print(f"sent voice reply for id={mid} server_message_id={resp.get('message_id','')}")
    return 0

def push_voice(text, with_context=False, priority="normal"):
    _rl = proactive_gate(priority, {"kind": "voice", "text": text,
                                    "priority": priority})
    if _rl:
        return _rl
    acct = load_account()
    entries = [e for e in queue_entries() if e.get("from_user_id")]
    if not entries:
        print("no queue entry to identify the bound user"); return 1
    entry = entries[-1]
    token = entry.get("context_token", "") if with_context else ""
    resp = send_voice_item(acct, entry["from_user_id"], token, text)
    if resp.get("ret") not in (None, 0):
        rl_record(resp)
        print(f"push-voice failed ret={resp.get('ret')} errmsg={resp.get('errmsg','')}"); return 1
    try:
        with open(os.path.join(BRIDGE_DIR, "sent.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": now_iso(), "text": "[语音] " + text},
                               ensure_ascii=False) + "\n")
    except OSError:
        pass
    rl_record(resp)
    print(f"pushed voice server_message_id={resp.get('message_id','')}")
    maybe_flush_pending(acct, entry["from_user_id"], token, "after-push")
    return 0

def synthesize_mp3_file(text):
    """Piper TTS -> mp3 file for file_item delivery."""
    venv_py = os.path.join(BRIDGE_DIR, "tts-venv", "bin", "python")
    py = venv_py if os.path.exists(venv_py) else sys.executable
    fd, mp3 = tempfile.mkstemp(suffix=".mp3", prefix="angel-voice-")
    os.close(fd)
    p = subprocess.run([py, os.path.join(BRIDGE_DIR, "tts.py"), mp3],
                       input=text.encode("utf-8"), capture_output=True, timeout=120)
    if p.returncode != 0:
        raise RuntimeError(f"tts failed: {p.stderr.decode('utf-8', 'replace')[-300:]}")
    return mp3

def send_voice_file_item(acct, to_user_id, context_token, text):
    """Send TTS as an mp3 file attachment (file_item, media_type FILE=3).

    iLink silently drops native bot voice bubbles on some accounts even
    when sendmessage succeeds (verified 2026-12-12: mp3 encode_type=7 and
    SILK encode_type=6 voice_items both never arrived, text did). File
    items follow official plugin send.ts sendFileMessageWeixin exactly:
    type=4, file_item{media{encrypt_query_param, aes_key=base64(hex),
    encrypt_type:1}, file_name, len=str(plaintext bytes)}.
    """
    mp3 = synthesize_mp3_file(text)
    try:
        up = upload_media(acct, to_user_id, mp3, media_type=3)  # FILE
    finally:
        try: os.unlink(mp3)
        except OSError: pass
    body = {"msg": {
        "from_user_id": "", "to_user_id": to_user_id,
        "client_id": f"muse-bridge-{uuid.uuid4()}",
        "message_type": 2, "message_state": 2,
        "item_list": [{"type": 4, "file_item": {
            "media": {"encrypt_query_param": up["download_param"],
                      "aes_key": base64.b64encode(up["aeskey_hex"].encode()).decode(),
                      "encrypt_type": 1},
            "file_name": "Angel语音.mp3",
            "len": str(up["file_size"]),
        }}],
        "context_token": context_token or None,
    }}
    resp = api_post(acct, "ilink/bot/sendmessage", body, timeout=15)
    if resp.get("ret") in (None, 0):
        quota_count(1)
    return resp

def push_voice_file(text, with_context=False, priority="normal"):
    _rl = proactive_gate(priority, {"kind": "voice_file", "text": text,
                                    "priority": priority})
    if _rl:
        return _rl
    acct = load_account()
    entries = [e for e in queue_entries() if e.get("from_user_id")]
    if not entries:
        print("no queue entry to identify the bound user"); return 1
    entry = entries[-1]
    token = entry.get("context_token", "") if with_context else ""
    resp = send_voice_file_item(acct, entry["from_user_id"], token, text)
    if resp.get("ret") not in (None, 0):
        rl_record(resp)
        print(f"push-voice-file failed ret={resp.get('ret')} errmsg={resp.get('errmsg','')}"); return 1
    try:
        with open(os.path.join(BRIDGE_DIR, "sent.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": now_iso(), "text": "[语音文件] " + text},
                               ensure_ascii=False) + "\n")
    except OSError:
        pass
    rl_record(resp)
    print(f"pushed voice file server_message_id={resp.get('message_id','')}")
    maybe_flush_pending(acct, entry["from_user_id"], token, "after-push")
    return 0

def _media_stats():
    total, count, oldest = 0, 0, None
    for root, _dirs, files in os.walk(MEDIA_DIR):
        for name in files:
            try:
                st = os.stat(os.path.join(root, name))
            except OSError:
                continue
            total += st.st_size; count += 1
            oldest = st.st_mtime if oldest is None else min(oldest, st.st_mtime)
    return total, count, oldest

def health():
    """One-command self-check (round-2 merge). Exit 0 healthy,
    1 degraded (backlog/stale), 2 down/auth-stale."""
    st = load_state(); entries = queue_entries()
    pid = ""
    try: pid = open(PIDFILE).read().strip()
    except Exception: pass
    alive = bool(pid) and os.path.exists(f"/proc/{pid}")
    now = datetime.now(timezone.utc)
    def age(key):
        v = st.get(key)
        try:
            return (now - datetime.fromisoformat(v)).total_seconds() if v else None
        except Exception:
            return None
    pending = [e for e in entries if not e.get("processed")]
    pending_age = None
    if pending:
        try:
            pending_age = (now - datetime.fromisoformat(
                pending[0]["ts"])).total_seconds()
        except Exception:
            pass
    media_bytes, media_count, _ = _media_stats()
    try:
        unknown = len(json.load(open(UNKNOWN_SENDERS, encoding="utf-8")))
    except Exception:
        unknown = 0
    problems = []
    if not alive:
        problems.append("serve not alive")
    if st.get("status") == "auth_stale":
        problems.append("auth stale: user must rebind ClawBot")
    elif st.get("status") != "polling":
        problems.append(f"state_status={st.get('status')}")
    if age("last_poll_ok") is None or age("last_poll_ok") > 180:
        problems.append("last_poll_ok stale")
    # Periodic renewal defaults OFF (official-plugin behavior), so a
    # stale refresh timestamp is only a problem when renewal is on.
    if int(st.get("session_refresh_sec") or 0) > 0 and (
            age("last_session_refresh") is None
            or age("last_session_refresh") > 420):
        problems.append("session refresh stale")
    if pending_age is not None and pending_age > 600:
        problems.append(f"pending backlog {len(pending)} oldest "
                        f"{int(pending_age)}s")
    print(json.dumps({
        "healthy": not problems, "problems": problems,
        "serve_alive": alive, "state_status": st.get("status"),
        "last_poll_ok_age_sec": age("last_poll_ok"),
        "last_session_refresh_age_sec": age("last_session_refresh"),
        "last_inbound_at": st.get("last_inbound_at"),
        "queue_total": len(entries), "queue_pending": len(pending),
        "pending_oldest_age_sec": pending_age,
        "media_files": media_count, "media_bytes": media_bytes,
        "unknown_senders": unknown,
        "quote_cache_entries": len(_load_quote_cache()["by_id"]),
    }, ensure_ascii=False, indent=1))
    if not alive or st.get("status") == "auth_stale":
        return 2
    return 1 if problems else 0

def prune_media(max_age_days=30, max_total_mb=500, dry_run=False):
    """Delete media older than max_age_days, then oldest-first down
    to max_total_mb. Files referenced by the quote cache are kept."""
    referenced = {e.get("media_path") for e in
                  _load_quote_cache()["by_id"].values()
                  if e.get("media_path")}
    files = []
    for root, _dirs, names in os.walk(MEDIA_DIR):
        for name in names:
            path = os.path.join(root, name)
            try:
                st = os.stat(path)
            except OSError:
                continue
            files.append((st.st_mtime, st.st_size, path))
    files.sort()
    cutoff = time.time() - max_age_days * 86400
    total = sum(s for _m, s, _p in files)
    removed, freed = 0, 0
    for mtime, size, path in files:
        if path in referenced:
            continue
        if mtime < cutoff or total - freed > max_total_mb << 20:
            if not dry_run:
                try:
                    os.unlink(path)
                except OSError:
                    continue
            removed += 1; freed += size
    print(json.dumps({"dry_run": dry_run, "removed": removed,
                      "freed_bytes": freed,
                      "kept_referenced": len(referenced)},
                     ensure_ascii=False))
    return 0

def status():
    acct = load_account(); st = load_state(); entries = queue_entries()
    pid = ""
    try: pid = open(PIDFILE).read().strip()
    except Exception: pass
    alive = bool(pid) and os.path.exists(f"/proc/{pid}")
    print(json.dumps({
        "account_id": acct["account_id"], "base_url": acct["base_url"],
        "serve_pid": pid or None, "serve_alive": alive,
        "state_status": st.get("status"), "last_poll_ok": st.get("last_poll_ok"),
        "last_session_refresh": st.get("last_session_refresh"),
        "last_session_refresh_error": st.get("last_session_refresh_error"),
        "last_inbound_at": st.get("last_inbound_at"),
        "queue_total": len(entries),
        "queue_unprocessed": sum(1 for e in entries if not e.get("processed")),
        "ratelimit_phase": _rl_load().get("phase", "normal"),
        "ratelimit_level": _rl_load().get("level", 0),
        "quota_remaining": _quota_remaining(_rl_load()),
        "quota_limit": QUOTA_LIMIT,
        "pending_count": len(_rl_load().get("pending") or []),
    }, ensure_ascii=False, indent=1))
    return 0

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("serve"); sub.add_parser("status")
    sub.add_parser("health")
    sub.add_parser("ratelimit-status")
    sub.add_parser("ratelimit-reset")
    p = sub.add_parser("prune-media")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--max-mb", type=int, default=500)
    p.add_argument("--dry-run", action="store_true")
    p = sub.add_parser("send"); p.add_argument("--id", required=True); p.add_argument("--text")
    p.add_argument("--force", action="store_true",
                   help="skip pre-send burst re-check")
    p = sub.add_parser("push"); p.add_argument("--text")
    p.add_argument("--with-context", action="store_true",
                   help="one-shot fallback: carry latest inbound context_token")
    p.add_argument("--priority", choices=["low", "normal", "high"],
                   default="normal",
                   help="low=companion rounds (deferred first when quota "
                        "is low), high=important notices (may use reserve)")
    p = sub.add_parser("send-voice"); p.add_argument("--id", required=True); p.add_argument("--text")
    p = sub.add_parser("push-voice"); p.add_argument("--text")
    p.add_argument("--with-context", action="store_true")
    p.add_argument("--priority", choices=["low", "normal", "high"],
                   default="normal")
    p = sub.add_parser("push-voice-file"); p.add_argument("--text")
    p.add_argument("--with-context", action="store_true")
    p.add_argument("--priority", choices=["low", "normal", "high"],
                   default="normal")
    p = sub.add_parser("send-media"); p.add_argument("--id", required=True)
    p.add_argument("--file", required=True); p.add_argument("--text", default="")
    p.add_argument("--force", action="store_true")
    p = sub.add_parser("push-media"); p.add_argument("--file", required=True)
    p.add_argument("--text", default="")
    p.add_argument("--with-context", action="store_true")
    p.add_argument("--priority", choices=["low", "normal", "high"],
                   default="normal")
    a = ap.parse_args()
    os.makedirs(BRIDGE_DIR, exist_ok=True)
    if a.cmd == "serve": sys.exit(serve())
    if a.cmd == "status": sys.exit(status())
    if a.cmd == "ratelimit-status": sys.exit(ratelimit_status())
    if a.cmd == "ratelimit-reset": sys.exit(ratelimit_reset())
    if a.cmd == "health": sys.exit(health())
    if a.cmd == "prune-media":
        sys.exit(prune_media(a.days, a.max_mb, a.dry_run))
    if a.cmd == "send-media":
        sys.exit(send_media(a.id, a.file, a.text or "", force=a.force))
    if a.cmd == "push-media":
        sys.exit(push_media(a.file, a.text or "",
                            with_context=a.with_context,
                            priority=a.priority))
    text = a.text if a.text is not None else sys.stdin.read()
    if a.cmd == "push": sys.exit(push(text, with_context=a.with_context, priority=a.priority))
    if a.cmd == "push-voice": sys.exit(push_voice(text, with_context=a.with_context, priority=a.priority))
    if a.cmd == "push-voice-file": sys.exit(push_voice_file(text, with_context=a.with_context, priority=a.priority))
    if a.cmd == "send-voice": sys.exit(send_voice(a.id, text))
    sys.exit(send(a.id, text, force=a.force))
