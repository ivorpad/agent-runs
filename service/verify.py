"""Live verification through ALB -> execute-api VPC endpoint -> private REST API (STREAM) -> Lambda."""
import json, sys, threading, time, urllib.error, urllib.request, uuid
import boto3

R = "eu-west-2"
out = {o["OutputKey"]: o["OutputValue"] for o in json.load(open("service/outputs.json"))}
BASE, API_ID = f"http://{out['AlbDns']}/prod", out["ApiId"]
results, lock = {}, threading.Lock()
_tl = threading.local()  # each check runs as its own owner: one owner may have only MAX_ACTIVE_RUNS live runs


def me():
    return getattr(_tl, "owner", "alice")


def req(method, path, owner=..., body=None, timeout=30):
    owner = me() if owner is ... else owner
    h = {"x-apigw-api-id": API_ID, "Content-Type": "application/json"}
    if owner:
        h["x-owner"] = owner
    r = urllib.request.Request(BASE + path, method=method, headers=h, data=json.dumps(body).encode() if body is not None else None)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def stream(run_id, owner=..., after=0, on_event=None):
    owner = me() if owner is ... else owner
    """The client contract (README Step 2): stream; on `idle`, poll status until the run has new
    events or has ended, then stream again from the last id. Returns (lines with arrival times,
    events from the log). Idle frames stay in lines; prints nothing."""
    t0, lines, events = time.time(), [], []
    while True:
        r = urllib.request.Request(f"{BASE}/api/runs/{run_id}/stream?after={after}",
                                   headers={"x-apigw-api-id": API_ID, "x-owner": owner})
        idle = None
        with urllib.request.urlopen(r, timeout=900) as resp:
            for raw in resp:
                s = raw.decode().rstrip("\n")
                if not s:
                    continue
                lines.append((round(time.time() - t0, 2), s))
                if s.startswith("id: "):
                    after = int(s[4:])
                elif s.startswith("data: "):
                    e = json.loads(s[6:])
                    if e["type"] == "idle":
                        idle = e
                        continue
                    events.append(e)
                    if on_event:
                        on_event(e)
        if idle is None:
            return lines, events
        while True:
            _, st = req("GET", f"/api/runs/{run_id}", owner=owner)
            if st["last_seq"] > after or st["status"] in ("completed", "cancelled", "failed"):
                break
            time.sleep(idle["poll_after_ms"] / 1000)


def text_of(events):
    return "".join(e.get("delta", "") for e in events if e["type"] == "text")


def record(name, ok, detail):
    with lock:
        results[name] = (ok, detail)


def t_alb_quiet_and_budget():
    chat = "c-" + uuid.uuid4().hex[:6]
    s, b = req("POST", f"/api/chats/{chat}/runs", body={"q": "Use slow_lookup for order A1 with seconds=90, then tell me in one sentence when it shipped."})
    lines, ev = stream(b["run_id"])
    idles = [t for t, l in lines if l.startswith('data: {"type": "idle"')]
    kinds = [e["type"] for e in ev]
    ok = s == 202 and ev[-1]["type"] == "done" and len(idles) >= 1 and "continued" in kinds and "monday" in text_of(ev).lower()
    record("ALB hop, 90 s quiet tool ends the stream idle, resume; budget continuation", ok,
           f"idle at {idles}; events {[k for k in kinds if k != 'text']}; "
           f"continued={[e for e in ev if e['type']=='continued']}; answer={text_of(ev)!r}")


def t_owner_checks():
    chat = "c-" + uuid.uuid4().hex[:6]
    s, b = req("POST", f"/api/chats/{chat}/runs", body={"q": "Say hi in two words."})
    rid = b["run_id"]
    codes = {
        "other owner stream": req("GET", f"/api/runs/{rid}/stream", owner="mallory")[0],
        "other owner cancel": req("POST", f"/api/runs/{rid}/cancel", owner="mallory", body={})[0],
        "other owner input": req("POST", f"/api/runs/{rid}/input", owner="mallory", body={"text": "x"})[0],
        "other owner new run on chat": req("POST", f"/api/chats/{chat}/runs", owner="mallory", body={"q": "x"})[0],
        "no owner": req("GET", f"/api/runs/{rid}/stream", owner=None)[0],
        "unknown run": req("GET", "/api/runs/doesnotexist/stream")[0],
    }
    stream(rid)
    ok = codes == {"other owner stream": 403, "other owner cancel": 403, "other owner input": 403,
                   "other owner new run on chat": 403, "no owner": 401, "unknown run": 404}
    record("owner checks", ok, str(codes))


def t_chat_lease_and_memory():
    chat = "c-" + uuid.uuid4().hex[:6]
    s1, b1 = req("POST", f"/api/chats/{chat}/runs", body={"q": "My name is Ivo. Reply with one short sentence."})
    s2, b2 = req("POST", f"/api/chats/{chat}/runs", body={"q": "second message while the first runs"})
    _, ev1 = stream(b1["run_id"])
    s3, b3 = req("POST", f"/api/chats/{chat}/runs", body={"q": "What is my name? One word."})
    _, ev3 = stream(b3["run_id"])
    ok = s1 == 202 and s2 == 409 and s3 == 202 and "ivo" in text_of(ev3).lower()
    record("one run per chat (409) + conversation_id memory", ok,
           f"first={s1} concurrent={s2} ({b2.get('error')}) after-release={s3}; turn 2 answer={text_of(ev3)!r}")


def t_cancel():
    chat = "c-" + uuid.uuid4().hex[:6]
    _, b = req("POST", f"/api/chats/{chat}/runs", body={"q": "Write a 600-word story about a parcel's journey."})
    fired, stamps, t0 = [], {}, time.time()

    def on(e):
        if e["type"] == "text" and not fired:
            stamps["sent"] = time.time()
            stamps["first_text_s"] = round(stamps["sent"] - t0, 2)
            fired.append(req("POST", f"/api/runs/{b['run_id']}/cancel", body={})[0])
        if e["type"] == "cancelled":
            stamps["cancelled"] = time.time()
    _, ev = stream(b["run_id"], on_event=on)
    latency = round(stamps.get("cancelled", 0) - stamps.get("sent", 0), 2)
    words = len(text_of(ev).split())
    ok = fired == [202] and ev[-1]["type"] == "cancelled" and words < 550 and latency < 3
    record("cancel", ok, f"cancel http={fired}; first text {stamps.get('first_text_s')}s after start; "
           f"cancel->cancelled event {latency}s; words before stop={words} of ~600")


def t_steer_input():
    chat = "c-" + uuid.uuid4().hex[:6]
    _, b = req("POST", f"/api/chats/{chat}/runs", body={"q": "Write a 600-word story about a parcel's journey."})
    fired = []

    def on(e):
        if e["type"] == "text" and not fired:
            fired.append(req("POST", f"/api/runs/{b['run_id']}/input", body={"text": "Stop the story. Reply with only the word BANANA."})[0])
    _, ev = stream(b["run_id"], on_event=on)
    after = text_of(ev[[i for i, e in enumerate(ev) if e["type"] == "continued"][0]:]) if any(e["type"] == "continued" for e in ev) else ""
    ok = fired == [202] and ev[-1]["type"] == "done" and "banana" in after.lower()
    record("steer with new input", ok, f"input http={fired}; continued={[e for e in ev if e['type']=='continued']}; text after continue={after!r}")


def t_dead_worker_and_dlq():
    chat = "c-" + uuid.uuid4().hex[:6]
    _, b = req("POST", f"/api/chats/{chat}/runs", body={"q": "Use slow_lookup for order A1 with seconds=60.", "test_crash_after_s": 5})
    t0 = time.time()
    _, ev = stream(b["run_id"])
    lost_after = round(time.time() - t0, 1)
    sqs = boto3.client("sqs", region_name=R)
    vis, receives = int(out.get("QueueVisibilityS", "1800")), int(out.get("MaxReceiveCount", "5"))
    # A poison message crashes every worker that receives it, so it reaches the DLQ after
    # MaxReceiveCount receives, one visibility timeout apart.
    poison = {"kind": "test_poison", "run_id": "poison-" + uuid.uuid4().hex[:6], "owner": "alice"}
    sqs.send_message(QueueUrl=out["QueueUrl"], MessageBody=json.dumps(poison))
    # Meanwhile the crashed run's start message comes back after one visibility timeout. The run
    # is already failed, so the worker must take nothing: its log stays at the error event.
    time.sleep(vis + 60)
    _, after_redelivery = stream(b["run_id"], after=0)
    msgs, deadline = [], t0 + receives * vis + 180
    while time.time() < deadline and not any(poison["run_id"] in m["Body"] for m in msgs):
        msgs += sqs.receive_message(QueueUrl=out["DlqUrl"], MaxNumberOfMessages=10, WaitTimeSeconds=20).get("Messages", [])
    hit = [json.loads(m["Body"]) for m in msgs if poison["run_id"] in m["Body"]]
    lost = ev[-1]["type"] == "error" and "worker lost" in ev[-1]["message"]
    ok = lost and after_redelivery == ev and bool(hit)
    record("dead worker: error event; redelivery reruns nothing; poison -> DLQ", ok,
           f"stream ended after {lost_after}s with {ev[-1]}; log unchanged after redelivery: {after_redelivery == ev}; "
           f"DLQ record: {hit[:1]} after {round(time.time() - t0)}s")


tests = [t_alb_quiet_and_budget, t_owner_checks, t_chat_lease_and_memory, t_cancel, t_steer_input, t_dead_worker_and_dlq]
threads = [threading.Thread(target=lambda f=f: (lambda: f())() if True else None) for f in tests]


def safe(f):
    _tl.owner = f"{f.__name__}-{uuid.uuid4().hex[:4]}"
    try:
        f()
    except Exception as e:
        record(f.__name__, False, f"{type(e).__name__}: {e}")


only = set(sys.argv[1:])
tests = [f for f in tests if not only or f.__name__ in only]
threads = [threading.Thread(target=safe, args=(f,)) for f in tests]
[t.start() for t in threads]
[t.join() for t in threads]
for name, (ok, detail) in results.items():
    print(f"{'PASS' if ok else 'FAIL'}  {name}\n      {detail}\n")
sys.exit(0 if all(ok for ok, _ in results.values()) else 1)
