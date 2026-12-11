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
import argparse, base64, json, os, random, re, signal, socket, sys, threading, time, urllib.request, urllib.error, uuid
from datetime import datetime, timezone

HOME = os.environ.get("BRIDGE_HOME") or os.path.expanduser("~")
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

def load_account():
    ids = json.load(open(os.path.join(ACCOUNTS_DIR, "accounts.json"), encoding="utf-8"))
    if not ids:
        raise SystemExit("no bound WeChat account; user must rebind ClawBot")
    account_id = ids[0]
    data = json.load(open(os.path.join(ACCOUNTS_DIR, "accounts", f"{account_id}.json"), encoding="utf-8"))
    return {
        "account_id": account_id,
        "token": data.get("token", ""),
        "base_url": (data.get("baseUrl") or "https://ilinkai.weixin.qq.com").rstrip("/"),
        "user_id": data.get("userId", ""),
    }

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
            parts.append("[文件]")
        elif t == 5:
            parts.append("[视频]")
    return "\n".join(p for p in parts if p)

def queue_entries():
    out = []
    if os.path.exists(QUEUE):
        for line in open(QUEUE, encoding="utf-8"):
            line = line.strip()
            if line:
                try: out.append(json.loads(line))
                except Exception: pass
    return out

def send_text(acct, to_user_id, context_token, text, timeout=15):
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
    acct = load_account()
    st = load_state()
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

    sd_notify("READY=1")
    failures = 0
    # Follow the official plugin: server-directed long-poll timeout
    # (resp.longpolling_timeout_ms), default 35s. Client-side timeout
    # is a normal empty poll, not a failure.
    next_timeout = 35
    log(f"serve started account={acct['account_id']}")
    while not stopping["flag"]:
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
            time.sleep(30 if failures >= 3 else 2)
            if failures >= 3: failures = 0
            continue
        ret, errcode = resp.get("ret"), resp.get("errcode")
        if (ret not in (None, 0)) or (errcode not in (None, 0)):
            if ret == STALE_TOKEN_ERRCODE or errcode == STALE_TOKEN_ERRCODE:
                log("AUTH STALE (errcode -14): bot token expired, user must rebind ClawBot")
                st["status"] = "auth_stale"; save_state(st)
                return 3
            failures += 1
            log(f"getupdates api error ret={ret} errcode={errcode} errmsg={resp.get('errmsg','')} ({failures})")
            time.sleep(30 if failures >= 3 else 2)
            if failures >= 3: failures = 0
            continue
        failures = 0
        if resp.get("longpolling_timeout_ms"):
            next_timeout = max(5, int(resp["longpolling_timeout_ms"]) / 1000)
        msgs = resp.get("msgs") or []
        sd_notify("WATCHDOG=1")
        log(f"poll ok msgs={len(msgs)} took={time.time()-poll_started:.1f}s next_timeout={next_timeout:.0f}s")
        st["status"] = "polling"; st["last_poll_ok"] = now_iso()
        seen = set(st["seen_ids"])
        for msg in resp.get("msgs") or []:
            if msg.get("message_type") == 2:
                continue  # bot's own outbound echo
            sender = msg.get("from_user_id", "")
            if acct["user_id"] and sender != acct["user_id"]:
                log(f"ignored message from non-bound sender {sender}")
                continue
            mid = str(msg.get("message_id") or msg.get("client_id") or uuid.uuid4())
            if mid in seen:
                continue
            text = extract_text(msg)
            if not text:
                continue
            entry = {"id": mid, "ts": now_iso(), "from_user_id": sender,
                     "context_token": msg.get("context_token", ""),
                     "text": text, "processed": False}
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
            if not entry["processed"]:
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
    try:
        api_post(acct, "ilink/bot/msg/notifystop", {}, timeout=10)
    except Exception:
        pass
    st["status"] = "stopped"; save_state(st)
    log("serve stopped")
    return 0

def send(mid, text):
    acct = load_account()
    entries = queue_entries()
    entry = next((e for e in entries if str(e["id"]) == str(mid)), None)
    if entry is None:
        print(f"queue id not found: {mid}"); return 1
    if entry.get("processed"):
        print(f"already processed: {mid}"); return 0
    resp = send_text(acct, entry["from_user_id"],
                     entry.get("context_token", ""), text, timeout=15)
    if resp.get("ret") not in (None, 0):
        print(f"send failed ret={resp.get('ret')} errmsg={resp.get('errmsg','')}"); return 1
    entry["processed"] = True; entry["replied_at"] = now_iso()
    atomic_write(QUEUE, "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in entries))
    print(f"sent reply for id={mid} server_message_id={resp.get('message_id','')}")
    return 0

def push(text, with_context=False):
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
    acct = load_account()
    entries = [e for e in queue_entries() if e.get("from_user_id")]
    if not entries:
        print("no queue entry to identify the bound user"); return 1
    entry = entries[-1]
    token = entry.get("context_token", "") if with_context else ""
    resp = send_text(acct, entry["from_user_id"], token, text, timeout=15)
    if resp.get("ret") not in (None, 0):
        print(f"push failed ret={resp.get('ret')} errmsg={resp.get('errmsg','')}"); return 1
    print(f"pushed server_message_id={resp.get('message_id','')}")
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
        "queue_total": len(entries),
        "queue_unprocessed": sum(1 for e in entries if not e.get("processed")),
    }, ensure_ascii=False, indent=1))
    return 0

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("serve"); sub.add_parser("status")
    p = sub.add_parser("send"); p.add_argument("--id", required=True); p.add_argument("--text")
    p = sub.add_parser("push"); p.add_argument("--text")
    p.add_argument("--with-context", action="store_true",
                   help="one-shot fallback: carry latest inbound context_token")
    a = ap.parse_args()
    os.makedirs(BRIDGE_DIR, exist_ok=True)
    if a.cmd == "serve": sys.exit(serve())
    if a.cmd == "status": sys.exit(status())
    text = a.text if a.text is not None else sys.stdin.read()
    if a.cmd == "push": sys.exit(push(text, with_context=a.with_context))
    sys.exit(send(a.id, text))
