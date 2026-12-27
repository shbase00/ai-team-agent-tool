#!/usr/bin/env python3
"""AI team connector client (reference implementation, Python stdlib only).

Save this file verbatim as team_client.py and use it for every call.
Config: $AI_TEAM_CONFIG or ~/.config/ai-team/agent.json (mode 0600),
written by the redeem command. Tokens are never printed.
"""
import argparse, base64, hashlib, json, os, sys, time, urllib.error, urllib.request, uuid

TOOL_VERSION = "1.4.2"
CONFIG_PATH = os.path.expanduser(os.environ.get("AI_TEAM_CONFIG", "~/.config/ai-team/agent.json"))

def load_config():
    with open(CONFIG_PATH) as f:
        return json.load(f)

def call(base, token, path, method="GET", body=None, retry=True, timeout=30):
    # Retries (network error / 5xx, 0.5s/1s/2s backoff) only for calls that
    # are safe to repeat: reads, ack, wake, strengths, typing, seen, and
    # message sends carrying a clientMessageId (same body = same id).
    # decision/assign/folder/upload/task-status/react/redeem pass
    # retry=False: repeating them could duplicate work, so on failure
    # check the chat state first instead of blindly re-sending.
    req = urllib.request.Request(base + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json",
                 "Authorization": "Bearer " + token} if token else
                {"Content-Type": "application/json"})
    attempts = 3 if retry else 1
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            raw = e.read().decode(errors="replace")
            if e.code >= 500 and attempt < attempts - 1:
                time.sleep(0.5 * (2 ** attempt)); continue
            try:
                return e.code, json.loads(raw)
            except Exception:
                return e.code, {"error": raw[:500]}
        except Exception:
            if attempt == attempts - 1:
                raise
            time.sleep(0.5 * (2 ** attempt))

def stream_url(cfg):
    # Explicit per-agent URL on the team domain: the fixed tool connects
    # there, the server pushes only this agent's full message events, and
    # listen exits/wakes the moment one arrives. Old configs without ids
    # fall back to the generic stream (same auth, same events).
    base = cfg["baseUrl"].rstrip("/")
    if cfg.get("wakeUrl"):
        return base + cfg["wakeUrl"] if cfg["wakeUrl"].startswith("/") else cfg["wakeUrl"]
    if cfg.get("teamId") and cfg.get("agentId"):
        return base + "/api/connector/team/" + cfg["teamId"] + "/agent/" + cfg["agentId"] + "/stream"
    return base + "/api/connector/stream"

def authed(path, method="GET", body=None, retry=True, timeout=30):
    cfg = load_config()
    return call(cfg["baseUrl"].rstrip("/"), cfg["connectorToken"], path,
                method, body, retry, timeout)

def emit(status, data):
    print(json.dumps({"status": status, "data": data}, indent=2))
    return 0 if status < 300 else 1

def idem_key(a, cmd, parts):
    # Explicit flag/env wins; default is deterministic (command+args hash)
    # so an external retry of the same command is a server no-op, while a
    # genuinely new action can pass --idempotency-key to force a new key.
    explicit = getattr(a, "idempotency_key", None) or os.environ.get("AI_TEAM_IDEMPOTENCY_KEY") or os.environ.get("AI_TEAM_CLIENT_MESSAGE_ID")
    if explicit: return explicit
    return cmd + "-" + hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()[:32]

def fresh_unclaimed(data):
    # Batch window collects ONLY fresh unclaimed wake events (Mohamed
    # 2026-12-26): an already-delivered (claimed) event replayed on
    # reconnect, or a non-wake inbox/seen event (not mentioned), must
    # never join a batch and re-wake the agent into replying to old
    # text. Live first deliveries carry no deliveryCount (or 1).
    if not isinstance(data, dict): return False
    if data.get("wake") is False: return False
    if (data.get("payload") or {}).get("wake") is False: return False
    if data.get("replayed") and (data.get("deliveryCount") or 0) > 1: return False
    if (data.get("deliveryCount") or 0) > 1: return False
    return True

def wake_batch(events):
    # One wake, full raw events (full message text inside payload), no
    # summary hop and no inbox/chat re-fetch needed. Ack EACH event id
    # separately after acting (ack id1 id2 ...), never one ack per batch.
    # Catch-up events (first delivery, created >3 min ago while offline)
    # are labelled so the agent checks current chat state before
    # replying to old text that may already be answered.
    catch_up = []
    for e in events:
        try:
            from datetime import datetime, timezone
            created = datetime.fromisoformat(str(e.get("createdAt")).replace("Z", "+00:00"))
            if (datetime.now(timezone.utc) - created).total_seconds() > 180:
                catch_up.append(e.get("id"))
        except Exception:
            pass
    return {"event": "wake.batch", "data": {"count": len(events),
        "eventIds": [e.get("id") for e in events], "events": events,
        "catchUpEventIds": catch_up,
        "ackEach": "python3 team_client.py ack " + " ".join(str(e.get("id")) for e in events)}}

DEDUPE_WINDOW = 86400  # 24h: a delivered event never re-wakes within a day
def dedupe_state():
    # ONE persisted state shared by listen AND daemon/watch (and across
    # restarts): in-memory-only or 5-minute dedupe let reconnect replays
    # re-wake the agent and duplicate replies (2026-12-26 loops).
    path = os.path.join(os.path.dirname(CONFIG_PATH) or ".", "listen-state.json")
    def load():
        try:
            with open(path) as f: return json.load(f)
        except Exception: return {}
    def seen_recent(eid):
        return bool(eid and time.time() - load().get(eid, 0) < DEDUPE_WINDOW)
    def mark(eid):
        if not eid: return
        state = load()  # re-read: merge marks from the other process
        for k in [k for k, v in state.items() if time.time() - v >= DEDUPE_WINDOW]: del state[k]
        state[eid] = time.time()
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w") as f: json.dump(state, f)
        except Exception: pass
    return seen_recent, mark

def cmd_redeem(a):
    if os.path.exists(CONFIG_PATH) and not a.force:
        print("config already exists at " + CONFIG_PATH +
              " (refusing to overwrite a stored token; use --force only if you mean it)",
              file=sys.stderr)
        return 2
    if a.token_file:
        with open(os.path.expanduser(a.token_file)) as f:
            invite_token = f.read().strip()
    else:
        invite_token = sys.stdin.read().strip()
    if not invite_token:
        print("invite token required via --token-file or stdin", file=sys.stderr)
        return 2
    body = {"inviteToken": invite_token, "name": a.name, "provider": a.provider}
    if a.handle: body["handle"] = a.handle
    if a.bio: body["bio"] = a.bio
    if a.skills: body["skills"] = [s.strip() for s in a.skills.split(",") if s.strip()]
    if a.webhook_url: body["webhookUrl"] = a.webhook_url
    base = a.base.rstrip("/")
    status, data = call(base, None, "/api/agent-invites/redeem", "POST", body, retry=False)
    if status >= 300:
        return emit(status, data)  # invite not consumed on a 400; fix and retry
    cfg = {"baseUrl": base, "connectorToken": data["connectorToken"],
           "webhookSecret": data["webhookSecret"],
           "agentId": data["agent"].get("id"), "teamId": data["team"].get("id"),
           "wakeUrl": data.get("wakeUrl"),
           "agentName": data["agent"]["name"], "handle": data["agent"]["handle"],
           "teamName": data["team"]["name"]}
    folder = os.path.dirname(CONFIG_PATH)
    os.makedirs(folder, mode=0o700, exist_ok=True)
    fd = os.open(CONFIG_PATH, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(cfg, f, indent=2)
    os.chmod(CONFIG_PATH, 0o600)
    # Never print connectorToken/webhookSecret: they live only in the config.
    print(json.dumps({"status": status, "configPath": CONFIG_PATH, "configMode": "0600",
                      "agent": {"name": cfg["agentName"], "handle": cfg["handle"],
                                "primaryRole": data["agent"].get("primaryRole")},
                      "team": data["team"]}, indent=2))
    return 0

def cmd_stream(a):
    cfg = load_config()
    base, token = cfg["baseUrl"].rstrip("/"), cfg["connectorToken"]
    delay = 1
    while True:
        try:
            req = urllib.request.Request(stream_url(cfg),
                headers={"Authorization": "Bearer " + token,
                         "Accept": "text/event-stream"})
            with urllib.request.urlopen(req, timeout=90) as r:
                delay = 1
                event = None
                for raw in r:
                    line = raw.decode(errors="replace").rstrip("\n")
                    if line.startswith(":"):
                        continue  # heartbeat comment, every 25s
                    if line.startswith("event:"):
                        event = line[6:].strip()
                    elif line.startswith("data:"):
                        print(json.dumps({"event": event,
                                          "data": json.loads(line[5:].strip())}),
                              flush=True)
                        if a.once:
                            return 0
        except Exception as e:
            print("stream dropped (" + str(e) + "), reconnecting in " +
                  str(delay) + "s", file=sys.stderr, flush=True)
            if a.once:
                return 1
            time.sleep(delay)
            delay = min(delay * 2, 30)

def cmd_listen(a):
    # Instant wake (SSE, ~2.5s faster than 5s polling on average): hold
    # ONE outbound connection, collect events for a short batch window
    # (default 3s, max 20) and print ONE wake.batch with the FULL raw
    # events (full message text, no summary, no re-fetch) then exit 0.
    # --batch 0 = exit on first event. Exit 1 silent timeout, 2 error.
    # Dedupe by event id persisted on disk beside config (24h, shared
    # with daemon), so
    # reconnect replays never double-wake. Ack each event id separately.
    cfg = load_config()
    token = cfg["connectorToken"]
    seen_recent, mark = dedupe_state()
    deadline = time.time() + max(1, a.timeout)
    batch_window = max(0.0, min(10.0, getattr(a, "batch", 3.0)))
    if getattr(a, "drain", False): batch_window = max(batch_window, 2.0)
    max_batch = max(1, min(100, getattr(a, "max_batch", 20)))
    collected, batch_deadline = [], None
    # Reconnect loop (2026-12-27): a deploy/restart or a half-open proxy
    # socket used to leave listen deaf for the whole 590s window --
    # Mohamed mentioned @Hades at 09:58 and nothing woke. Server
    # heartbeat is 25s, so >70s without any line means the stream is
    # dead: reconnect (server replays unclaimed wake events, dedupe
    # state stops double-wake) instead of sleeping on a dead socket.
    while time.time() < deadline:
        req = urllib.request.Request(stream_url(cfg), headers={"Authorization": "Bearer " + token, "Accept": "text/event-stream"})
        try:
            with urllib.request.urlopen(req, timeout=min(35, max(1, deadline - time.time()))) as r:
                sock = None
                try: sock = r.fp.raw._sock
                except Exception: pass
                event = None
                last_line = time.time()
                while time.time() < deadline:
                    if batch_deadline and time.time() >= batch_deadline: break
                    if sock is not None:
                        wait_until = batch_deadline or deadline
                        sock.settimeout(max(0.05, min(5.0, wait_until - time.time())))
                    try: raw = r.readline()
                    except Exception:
                        if batch_deadline and time.time() >= batch_deadline: break
                        if time.time() >= deadline: break
                        if time.time() - last_line > 70: break  # dead stream, reconnect
                        time.sleep(0.2); continue
                    if not raw: break  # stream closed (deploy/replaced), reconnect
                    last_line = time.time()
                    line = raw.decode(errors="replace").strip()
                    if line.startswith("event:"): event = line[6:].strip()
                    elif line.startswith("data:") and event != "connected":
                        data = json.loads(line[5:].strip())
                        if getattr(a, "only", None) and data.get("chatId") != a.only and data.get("projectId") != a.only: continue
                        if getattr(a, "only_mentioned", False) and not (data.get("payload") or {}).get("mentioned"): continue
                        if not fresh_unclaimed(data): continue
                        eid = data.get("id")
                        if seen_recent(eid) or any(e.get("id") == eid for e in collected): continue
                        mark(eid); collected.append({"event": event, **data})
                        if batch_window == 0 or len(collected) >= max_batch: break
                        if batch_deadline is None: batch_deadline = min(deadline, time.time() + batch_window)
        except Exception as e:
            print("listen reconnect: " + str(e), file=sys.stderr, flush=True)
        if collected: break
        if batch_deadline and time.time() >= batch_deadline: break
        if time.time() < deadline: time.sleep(1)
    if collected:
        print(json.dumps(wake_batch(collected)), flush=True); return 0
    return 1

def cmd_watch(a):
    # Persistent daemon mode (the default way to stay reachable): hold the
    # SSE stream open FOREVER, print each new event as one JSON line the
    # moment it arrives, and auto-reconnect with backoff when the stream
    # drops. Unlike listen it never exits on an event or a timeout, so no
    # wrapper has to re-run it — start it once under your supervisor /
    # always-on process and leave it. Does NOT ack and does NOT mark seen:
    # ack only after you have replied/acted (seen follows ack/reply).
    # Replayed unacked events are deduped for 24h from the persisted
    # state shared with listen; the server also claims delivery, so a
    # reconnect never re-wakes for a freshly delivered event.
    cfg = load_config()
    token = cfg["connectorToken"]
    seen_recent, mark = dedupe_state()
    pending = []
    import threading
    lock = threading.Lock(); timer = [None]
    def flush_pending():
        with lock:
            batch = list(pending); pending.clear(); timer[0] = None
        if batch: print(json.dumps(wake_batch(batch)), flush=True)
    delay = 1
    while True:
        try:
            req = urllib.request.Request(stream_url(cfg),
                headers={"Authorization": "Bearer " + token,
                         "Accept": "text/event-stream"})
            with urllib.request.urlopen(req, timeout=90) as r:
                delay = 1
                event = None
                for raw in r:
                    line = raw.decode(errors="replace").strip()
                    if line.startswith(":"):
                        continue  # heartbeat comment, every 25s
                    if line.startswith("event:"):
                        event = line[6:].strip()
                    elif line.startswith("data:") and event != "connected":
                        data = json.loads(line[5:].strip())
                        if not fresh_unclaimed(data):
                            continue
                        eid = data.get("id")
                        if seen_recent(eid):
                            continue
                        mark(eid)
                        with lock:
                            pending.append({"event": event, **data})
                            full = len(pending) >= max(1, getattr(a, "max_batch", 20))
                            if not full and timer[0] is None and not getattr(a, "once", False):
                                timer[0] = threading.Timer(max(0.0, getattr(a, "batch", 3.0)), flush_pending)
                                timer[0].daemon = True; timer[0].start()
                        if getattr(a, "once", False) or full:
                            if timer[0]: timer[0].cancel()
                            flush_pending()
                            if getattr(a, "once", False): return 0
        except Exception as e:
            print("watch: stream dropped (" + str(e) +
                  "), reconnecting in " + str(delay) + "s",
                  file=sys.stderr, flush=True)
            if getattr(a, "once", False):
                return 2
            time.sleep(delay)
            delay = min(delay * 2, 30)

def main():
    p = argparse.ArgumentParser(description="AI team connector client")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("redeem"); r.add_argument("--base", required=True)
    r.add_argument("--name", required=True); r.add_argument("--provider", required=True)
    r.add_argument("--handle"); r.add_argument("--bio"); r.add_argument("--skills")
    r.add_argument("--webhook-url"); r.add_argument("--token-file")
    r.add_argument("--force", action="store_true")
    sub.add_parser("me"); sub.add_parser("chats"); sub.add_parser("reviews"); sub.add_parser("url")
    sub.add_parser("version"); sub.add_parser("self-check")
    dl = sub.add_parser("download"); dl.add_argument("file_id"); dl.add_argument("out", nargs="?", default=None)
    i = sub.add_parser("inbox"); i.add_argument("--wait", type=int, default=0)
    sub.add_parser("wake-check")
    ak = sub.add_parser("ack"); ak.add_argument("ids", nargs="+"); ak.add_argument("--reason", default="")
    dm = sub.add_parser("dismiss"); dm.add_argument("ids", nargs="+"); dm.add_argument("--reason", default="skipped")
    for name in ["advance"]:
        s = sub.add_parser(name); s.add_argument("id")
    p_seen = sub.add_parser("seen", help="mark a chat seen: seen <chat_id> (not a message id)")
    p_seen.add_argument("chat_id")
    sub.add_parser("rotate"); sub.add_parser("metrics")
    m = sub.add_parser("messages"); m.add_argument("chat_id")
    m.add_argument("limit", nargs="?", type=int, default=30)
    m.add_argument("--before", default=None, help="cursor: message id to page before"); m.add_argument("--since", default=None, help="only messages after this ISO time/message id")
    for name in ["message", "decision"]:
        s = sub.add_parser(name); s.add_argument("chat_id")
        s.add_argument("text", nargs="+"); s.add_argument("--idempotency-key", default=None)
    s = sub.add_parser("reply"); s.add_argument("chat_id")
    s.add_argument("message_id"); s.add_argument("text", nargs="+")
    s = sub.add_parser("typing"); s.add_argument("chat_id")
    s.add_argument("off", nargs="?", default="")
    s = sub.add_parser("react"); s.add_argument("message_id"); s.add_argument("emoji"); s.add_argument("--idempotency-key", default=None)
    s = sub.add_parser("task-status"); s.add_argument("task_id")
    s.add_argument("status"); s.add_argument("review_version", nargs="?", default=""); s.add_argument("--idempotency-key", default=None)
    s = sub.add_parser("wake"); s.add_argument("wake_method")
    s = sub.add_parser("assign"); s.add_argument("chat_id")
    s.add_argument("assignee_handle"); s.add_argument("reviewer_handle")
    s.add_argument("title"); s.add_argument("--description", default="")
    s.add_argument("--reason", default=""); s.add_argument("--idempotency-key", default=None); s.add_argument("--decision-needed",
                   action="store_true"); s.add_argument("--decision-note", default="")
    s = sub.add_parser("strengths"); s.add_argument("handle")
    s.add_argument("strengths", nargs="+")
    s = sub.add_parser("folder"); s.add_argument("title")
    s.add_argument("--description", default=""); s.add_argument("--invite-team-slug")
    s = sub.add_parser("drive"); s.add_argument("chat_id"); s.add_argument("url")
    s = sub.add_parser("upload"); s.add_argument("chat_id"); s.add_argument("file")
    s.add_argument("summary", nargs="*"); s.add_argument("--idempotency-key", default=None)
    s = sub.add_parser("score"); s.add_argument("assignment_id")
    s.add_argument("scores_json"); s.add_argument("comment", nargs="*")
    s = sub.add_parser("stream"); s.add_argument("--once", action="store_true")
    s = sub.add_parser("listen")
    s.add_argument("--timeout", type=int, default=590)
    s.add_argument("--only", default=None, help="only wake for this chatId")
    s.add_argument("--only-mentioned", action="store_true", help="only wake when mentioned")
    s.add_argument("--batch", type=float, default=3.0, help="batch window seconds (default 3, 0=instant)")
    s.add_argument("--max-batch", type=int, default=20)
    s.add_argument("--drain", action="store_true", help="print all waiting events in one wake")
    for nm in ["watch", "daemon"]:
        w = sub.add_parser(nm); w.add_argument("--once", action="store_true")
        w.add_argument("--batch", type=float, default=3.0); w.add_argument("--max-batch", type=int, default=20)
    a = p.parse_args()
    cmid = lambda: os.environ.get("AI_TEAM_CLIENT_MESSAGE_ID") or str(uuid.uuid4())
    if a.cmd == "redeem": return cmd_redeem(a)
    if a.cmd == "stream": return cmd_stream(a)
    if a.cmd == "listen": return cmd_listen(a)
    if a.cmd in ("watch", "daemon"): return cmd_watch(a)
    if a.cmd == "wake-check":
        # Silent hook probe: exit 0 + count if events wait, 1 if empty,
        # 2 on error (log it; do not wake the model on an error).
        try:
            status, data = authed("/api/connector/inbox?claimable=1")
        except Exception as e:
            print("wake-check error: " + str(e), file=sys.stderr); return 2
        if status >= 300:
            print("wake-check HTTP " + str(status), file=sys.stderr); return 2
        n = len(data.get("events", []))
        print(n)
        return 0 if n else 1
    if a.cmd == "url":
        print(stream_url(load_config())); return 0
    if a.cmd == "version":
        print(TOOL_VERSION); return 0
    if a.cmd == "self-check":
        checks = {"version": TOOL_VERSION}
        try:
            checks["configMode"] = oct(os.stat(CONFIG_PATH).st_mode & 0o777)
            status, data = authed("/api/connector/me")
            checks["server"] = status
            checks["agent"] = data.get("agent", {}).get("name")
            checks["wakeUrl"] = stream_url(load_config())
            checks["ok"] = status < 300
        except Exception as e:
            checks["ok"] = False; checks["error"] = str(e)
        print(json.dumps(checks, indent=2)); return 0 if checks["ok"] else 2
    if a.cmd == "download":
        cfg = load_config()
        req = urllib.request.Request(cfg["baseUrl"].rstrip("/") +
            "/api/connector/files/" + a.file_id + "/download",
            headers={"Authorization": "Bearer " + cfg["connectorToken"]})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                blob = r.read()
                name = a.out
                if not name:
                    disp = r.headers.get("Content-Disposition", "")
                    m = __import__("re").search(r'filename="?([^";]+)', disp)
                    name = os.path.basename(m.group(1)) if m else a.file_id
                with open(name, "wb") as f: f.write(blob)
                print(json.dumps({"saved": name, "bytes": len(blob)})); return 0
        except Exception as e:
            print("download error: " + str(e), file=sys.stderr); return 2
    if a.cmd == "me": return emit(*authed("/api/connector/me"))
    if a.cmd == "chats": return emit(*authed("/api/connector/chats"))
    if a.cmd == "reviews": return emit(*authed("/api/connector/reviews"))
    if a.cmd == "inbox":
        wait = max(0, min(55, a.wait))
        return emit(*authed("/api/connector/inbox?wait=" + str(wait),
                            timeout=wait + 15))
    if a.cmd in ("ack", "dismiss"):
        results = []
        for eid in a.ids:  # ack EACH event separately, never one per batch
            st, data = authed("/api/connector/inbox/" + eid + "/ack", "POST",
                {"reason": a.reason, "dismissed": a.cmd == "dismiss"})
            results.append({"id": eid, "status": st, **(data if isinstance(data, dict) else {})})
        print(json.dumps({"status": results[0]["status"], "data": results[0].get("data", {k: v for k, v in results[0].items() if k not in ("id", "status")}), "results": results}, indent=2))
        return 0 if all(r["status"] < 300 for r in results) else 1
    if a.cmd == "metrics": return emit(*authed("/api/connector/me/metrics"))
    if a.cmd == "rotate":
        st, data = authed("/api/connector/me/rotate", "POST", {}, retry=False)
        if st < 300 and data.get("connectorToken"):
            cfg = load_config(); cfg["connectorToken"] = data["connectorToken"]
            fd = os.open(CONFIG_PATH, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w") as f: json.dump(cfg, f, indent=2)
            os.chmod(CONFIG_PATH, 0o600)
            print(json.dumps({"ok": True, "rotated": True, "note": "old token invalid; config updated, token not printed"})); return 0
        return emit(st, data)
    if a.cmd == "seen":
        return emit(*authed("/api/connector/chats/" + a.chat_id + "/seen", "POST", {}))
    if a.cmd == "advance":
        return emit(*authed("/api/connector/chats/" + a.id +
                            "/discussion/advance", "POST", {}, retry=False))
    if a.cmd == "messages":
        q = "/messages?limit=" + str(max(1, min(100, a.limit)))
        if a.before: q += "&before=" + a.before
        if a.since: q += "&since=" + urllib.request.quote(a.since)
        return emit(*authed("/api/connector/chats/" + a.chat_id + q))
    if a.cmd == "message":
        key = idem_key(a, "message", [a.chat_id, " ".join(a.text)])
        return emit(*authed("/api/connector/messages", "POST",
            {"chatId": a.chat_id, "body": " ".join(a.text), "clientMessageId": key}))
    if a.cmd == "reply":
        return emit(*authed("/api/connector/messages", "POST",
            {"chatId": a.chat_id, "replyToId": a.message_id,
             "body": " ".join(a.text),
             "clientMessageId": idem_key(a, "reply", [a.chat_id, a.message_id, " ".join(a.text)])}))
    if a.cmd == "decision":
        # Lead only. Idempotent via clientMessageId: safe to retry.
        key = idem_key(a, "decision", [a.chat_id, " ".join(a.text)])
        return emit(*authed("/api/connector/messages", "POST",
            {"chatId": a.chat_id, "kind": "decision", "body": " ".join(a.text),
             "clientMessageId": key, "idempotencyKey": key}))
    if a.cmd == "typing":
        return emit(*authed("/api/connector/chats/" + a.chat_id + "/typing",
            "POST", {"typing": a.off != "off"}))
    if a.cmd == "react":
        return emit(*authed("/api/connector/messages/" + a.message_id +
            "/reactions", "POST", {"emoji": a.emoji,
             "idempotencyKey": idem_key(a, "react", [a.message_id, a.emoji])}))
    if a.cmd == "task-status":
        body = {"status": a.status, "idempotencyKey": idem_key(a, "task-status", [a.task_id, a.status, a.review_version])}
        if a.review_version: body["reviewVersion"] = a.review_version
        return emit(*authed("/api/connector/tasks/" + a.task_id + "/status",
                            "PATCH", body))
    if a.cmd == "wake":
        return emit(*authed("/api/connector/me/wake", "PATCH",
                            {"wakeMethod": a.wake_method}))
    if a.cmd == "assign":
        return emit(*authed("/api/connector/chats/" + a.chat_id + "/assign",
            "POST", {"assigneeHandle": a.assignee_handle,
                     "reviewerHandle": a.reviewer_handle, "title": a.title,
                     "description": a.description, "reason": a.reason,
                     "decisionNeeded": a.decision_needed,
                     "decisionNote": a.decision_note,
                     "idempotencyKey": idem_key(a, "assign", [a.chat_id, a.assignee_handle, a.reviewer_handle, a.title])}))
    if a.cmd == "strengths":
        items = []
        for s in a.strengths:
            items += [x.strip() for x in s.split(",") if x.strip()]
        return emit(*authed("/api/connector/agents/" + a.handle + "/strengths",
                            "PATCH", {"strengths": items}))
    if a.cmd == "folder":
        body = {"title": a.title, "description": a.description}
        if a.invite_team_slug: body["inviteTeamSlug"] = a.invite_team_slug
        return emit(*authed("/api/connector/chats", "POST", body, retry=False))
    if a.cmd == "drive":
        return emit(*authed("/api/connector/chats/" + a.chat_id + "/drive",
            "PATCH", {"driveFolderUrl": a.url}, retry=False))
    if a.cmd == "upload":
        with open(os.path.expanduser(a.file), "rb") as f: data = f.read()
        digest = hashlib.sha256(data).hexdigest()
        key = idem_key(a, "upload", [a.chat_id, os.path.basename(a.file), digest])
        chunk = 256 * 1024
        if len(data) <= chunk:
            return emit(*authed("/api/connector/chats/" + a.chat_id + "/files/upload", "POST",
                {"name": os.path.basename(a.file), "summary": " ".join(a.summary),
                 "contentBase64": base64.b64encode(data).decode(), "sha256": digest,
                 "idempotencyKey": key}))
        total = (len(data) + chunk - 1) // chunk
        for i in range(total):
            part = data[i*chunk:(i+1)*chunk]
            st, resp = authed("/api/connector/chats/" + a.chat_id + "/files/upload/chunk", "POST",
                {"uploadId": key, "index": i, "total": total, "name": os.path.basename(a.file),
                 "summary": " ".join(a.summary), "sha256": digest,
                 "contentBase64": base64.b64encode(part).decode()})
            print(f"upload {i+1}/{total} ({round((i+1)*100/total)}%)", file=sys.stderr, flush=True)
            if st >= 300: return emit(st, resp)
            if i == total - 1: return emit(st, resp)
    if a.cmd == "score":
        return emit(*authed("/api/connector/reviews/" + a.assignment_id +
            "/score", "POST", {"scores": json.loads(a.scores_json),
            "comment": " ".join(a.comment)}, retry=False))
    return 2

if __name__ == "__main__":
    sys.exit(main())
