"""Many viewers on many owners' runs, through ALB -> private API (README Step 2 client contract).

    uv run python service/load_viewers.py [owners] [viewers_per_run] [tool_seconds]

Each owner starts one run whose tool call is quiet for tool_seconds; every viewer follows the run
to its terminal event: stream, and on `idle` poll status, then stream again; when the stream
function refuses (5xx/429), read GET /events instead. Prints what a stream holds: the seconds stream
requests were open (each one holds a stream-function instance) against the seconds viewers watched,
the peak of streams open at once, and refusals. Reads service/outputs.json.
"""

from __future__ import annotations

import json
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

out = {o["OutputKey"]: o["OutputValue"] for o in json.loads(Path("service/outputs.json").read_text())}
BASE, API_ID = f"http://{out['AlbDns']}/prod", out["ApiId"]
TERMINAL_EVENTS, TERMINAL_STATUS = ("done", "error", "cancelled"), ("completed", "cancelled", "failed")

lock = threading.Lock()
stats = {
    "open": 0,
    "peak_open": 0,
    "open_s": 0.0,
    "watch_s": 0.0,
    "streams": 0,
    "idles": 0,
    "refused": 0,
    "status_polls": 0,
    "event_polls": 0,
}


def bump(**kw: float) -> None:
    with lock:
        for k, v in kw.items():
            stats[k] += v
        stats["peak_open"] = max(stats["peak_open"], stats["open"])


def req(method: str, path: str, owner: str, body: object = None) -> tuple[int, dict]:
    h = {"x-apigw-api-id": API_ID, "x-owner": owner, "Content-Type": "application/json"}
    data = json.dumps(body).encode() if body is not None else None
    try:
        with urllib.request.urlopen(
            urllib.request.Request(BASE + path, method=method, headers=h, data=data), timeout=30
        ) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def watch(run_id: str, owner: str, result: list) -> None:
    """One viewer, to the run's terminal event. Appends the terminal event to result."""
    t0, after = time.time(), 0
    while True:
        r = urllib.request.Request(
            f"{BASE}/api/runs/{run_id}/stream?after={after}",
            headers={"x-apigw-api-id": API_ID, "x-owner": owner},
        )
        opened, idle, end = time.time(), None, None
        bump(open=1, streams=1)
        try:
            with urllib.request.urlopen(r, timeout=900) as resp:
                for raw in resp:
                    s = raw.decode().rstrip("\n")
                    if s.startswith("id: "):
                        after = int(s[4:])
                    elif s.startswith("data: "):
                        e = json.loads(s[6:])
                        if e["type"] == "idle":
                            idle = e
                        elif e["type"] in TERMINAL_EVENTS:
                            end = e
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504):
                raise
            bump(refused=1)
            _, body = req("GET", f"/api/runs/{run_id}/events?after={after}", owner)
            bump(event_polls=1)
            for ev in body["events"]:
                after = ev["seq"]
                if ev["type"] in TERMINAL_EVENTS:
                    end = ev
            if end is None:
                time.sleep(1)
        finally:
            bump(open=-1, open_s=time.time() - opened)
        if end is not None:
            bump(watch_s=time.time() - t0)
            result.append(end)
            return
        if idle is not None:
            bump(idles=1)
            while True:
                time.sleep(idle["poll_after_ms"] / 1000)
                _, st = req("GET", f"/api/runs/{run_id}", owner)
                bump(status_polls=1)
                if st["last_seq"] > after or st["status"] in TERMINAL_STATUS:
                    break


def main() -> None:
    owners, viewers, tool_s = (int(a) for a in (sys.argv[1:] + ["15", "2", "60"][len(sys.argv) - 1 :])[:3])
    tag = uuid.uuid4().hex[:6]
    q = f"Use slow_lookup for order A1 with seconds={tool_s}, then tell me in one sentence when it shipped."
    t0, runs = time.time(), []
    for i in range(owners):
        owner = f"load-{tag}-{i}"
        s, b = req("POST", f"/api/chats/c-{tag}-{i}/runs", owner, {"q": q})
        runs.append((owner, s, b))
    starts = [s for _, s, _ in runs]
    results: list = []
    threads = [
        threading.Thread(target=watch, args=(b["run_id"], owner, results))
        for owner, s, b in runs
        if s == 202
        for _ in range(viewers)
    ]
    [t.start() for t in threads]
    [t.join() for t in threads]
    wall = time.time() - t0
    kinds = {k: sum(1 for e in results if e["type"] == k) for k in TERMINAL_EVENTS}
    held = stats["open_s"] / stats["watch_s"] if stats["watch_s"] else 0
    print(
        json.dumps(
            {
                "owners": owners,
                "viewers_per_run": viewers,
                "tool_s": tool_s,
                "starts": {s: starts.count(s) for s in set(starts)},
                "viewers": len(threads),
                "terminal_events": kinds,
                "wall_s": round(wall, 1),
                "viewer_watch_s": round(stats["watch_s"]),
                "stream_open_s": round(stats["open_s"]),
                "share_of_watch_time_holding_a_lambda": round(held, 2),
                "peak_streams_open": stats["peak_open"],
                "stream_requests": stats["streams"],
                "idle_closes": stats["idles"],
                "refused_streams": stats["refused"],
                "status_polls": stats["status_polls"],
                "event_polls": stats["event_polls"],
                "window_utc": [
                    time.strftime("%H:%M:%S", time.gmtime(t0)),
                    time.strftime("%H:%M:%S", time.gmtime()),
                ],
            },
            indent=1,
        )
    )


if __name__ == "__main__":
    main()
