"""Local BFF for the demo chat UI (demo/web, Vercel AI SDK useChat with resume: true).

It serves the four routes the UI calls and turns the deployed service's run events into the AI SDK
UI message stream (ai-sdk.dev/docs/ai-sdk-ui/stream-protocol). The run itself lives on AWS: close
the tab or stop this process mid-answer, and the worker keeps going; reopening replays the run log
from seq 0, which is how useChat rebuilds the message.

Chats (title, messages, active run) are kept in demo/.state.json. The x-owner header stands in for
an auth layer. Usage, from the repo root: uv run python demo/bff.py   (reads service/outputs.json)
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

HERE = Path(__file__).parent
STATE = HERE / ".state.json"
OUTPUTS = json.loads((HERE.parent / "service/outputs.json").read_text())
_out = {o["OutputKey"]: o["OutputValue"] for o in OUTPUTS}
ALB = f"http://{_out['AlbDns']}/prod"
# The execute-api VPC endpoint picks the private API from this header (README Step 3, item 5).
OWNER = {"x-owner": "demo-user", "x-apigw-api-id": _out["ApiId"]}
UI_HEADERS = {"x-vercel-ai-ui-message-stream": "v1", "Cache-Control": "no-cache"}

_lock = threading.Lock()
app = FastAPI()
client = httpx.AsyncClient(base_url=ALB, headers=OWNER, timeout=httpx.Timeout(30, read=900))


def load() -> dict[str, Any]:
    return json.loads(STATE.read_text()) if STATE.exists() else {}


def update(chat_id: str, **changes: Any) -> dict[str, Any]:
    with _lock:
        chats = load()
        chat = chats.setdefault(chat_id, {"title": None, "messages": [], "active_run_id": None})
        chat.update(changes, updated_ms=int(time.time() * 1000))
        STATE.write_text(json.dumps(chats))
        return chat


def chat_of(chat_id: str) -> dict[str, Any]:
    return load().get(chat_id) or {"title": None, "messages": [], "active_run_id": None}


def sse(chunk: dict[str, Any]) -> str:
    return f"data: {json.dumps(chunk)}\n\n"


TERMINAL = ("completed", "cancelled", "failed")
REFUSED = (429, 500, 502, 503, 504)  # stream function at its reserved concurrency, or throttled


async def run_events(run_id: str) -> AsyncIterator[dict[str, Any] | None]:
    """One run's log events in order, up to its terminal event, from wherever they can be read
    (README Step 2). None is a keep-alive for the browser.

    - stream: SSE from the stream function, until a terminal event or `idle`;
    - idle: the run went quiet, so poll its status until it has new events or ended, then stream;
    - refused: the stream function is full, so read the same log as JSON and try again shortly.
    """
    after = 0
    while True:
        idle_ms: int | None = None
        try:
            async with client.stream("GET", f"/api/runs/{run_id}/stream", params={"after": after}) as r:
                if r.status_code in REFUSED:
                    await r.aread()
                    body = (await client.get(f"/api/runs/{run_id}/events", params={"after": after})).json()
                    for e in body["events"]:
                        after = e["seq"]
                        yield e
                        if e["type"] in ("done", "error", "cancelled"):
                            return
                    yield None
                    await asyncio.sleep(1)
                    continue
                if r.status_code != 200:
                    raise RuntimeError(f"stream HTTP {r.status_code}: {(await r.aread()).decode()[:200]}")
                buf = ""
                async for piece in r.aiter_text():
                    buf += piece
                    while "\n\n" in buf:
                        frame, buf = buf.split("\n\n", 1)
                        data = None
                        for line in frame.split("\n"):
                            if line.startswith("id: "):
                                after = int(line[4:])
                            elif line.startswith("data: "):
                                data = json.loads(line[6:])
                        if data is None:
                            yield None
                        elif data["type"] == "idle":
                            idle_ms = data["poll_after_ms"]
                        else:
                            yield data
                            if data["type"] in ("done", "error", "cancelled"):
                                return
        except httpx.HTTPError:
            await asyncio.sleep(1)  # dropped connection: reconnect after the last seq
            continue
        while idle_ms is not None:
            yield None
            await asyncio.sleep(idle_ms / 1000)
            try:
                s = (await client.get(f"/api/runs/{run_id}")).json()
            except httpx.HTTPError:
                continue
            if s["last_seq"] > after or s["status"] in TERMINAL:
                idle_ms = None


async def ui_stream(chat_id: str, run_id: str) -> AsyncIterator[str]:
    """Replay a run from seq 0 as one assistant message, following next_run_id to the run that took
    over unread input. Tool calls show as a reasoning part; everything else is text."""
    yield sse({"type": "start", "messageId": run_id})
    text, open_part, n = "", None, 0

    def switch(kind: str | None) -> list[str]:
        nonlocal open_part, n
        out = []
        if open_part and open_part[0] != kind:
            out.append(sse({"type": f"{open_part[0]}-end", "id": open_part[1]}))
            open_part = None
        if kind and not open_part:
            n += 1
            open_part = (kind, f"{run_id}-{n}")
            out.append(sse({"type": f"{kind}-start", "id": open_part[1]}))
        return out

    current: str | None = run_id
    while current is not None:
        nxt = None
        try:
            async for data in run_events(current):
                if data is None:
                    yield ": ping\n\n"
                    continue
                kind = data["type"]
                if kind == "text":
                    for c in switch("text"):
                        yield c
                    text += data["delta"]
                    yield sse({"type": "text-delta", "id": open_part[1], "delta": data["delta"]})
                elif kind in ("tool_called", "tool_output", "continued"):
                    for c in switch("reasoning"):
                        yield c
                    label = {
                        "tool_called": f"tool call: {data.get('detail')}",
                        "tool_output": f"tool output: {data.get('detail')}",
                        "continued": f"new invocation ({data.get('why')}, hop {data.get('hop')})",
                    }[kind]
                    yield sse({"type": "reasoning-delta", "id": open_part[1], "delta": label + "\n"})
                else:  # done | error | cancelled
                    nxt = data.get("next_run_id")
                    if kind == "cancelled":
                        for c in switch("text"):
                            yield c
                        yield sse({"type": "text-delta", "id": open_part[1], "delta": "\n\n_(stopped)_"})
                        text += "\n\n_(stopped)_"
                    if not nxt:
                        for c in switch(None):
                            yield c
                        if kind == "error":
                            yield sse({"type": "error", "errorText": data.get("message", "run failed")})
                        else:
                            yield sse({"type": "finish"})
        except RuntimeError as e:
            yield sse({"type": "error", "errorText": str(e)})
            update(chat_id, active_run_id=None)
            return
        if nxt:
            update(chat_id, active_run_id=nxt)
        current = nxt
    msg = {"id": run_id, "role": "assistant", "parts": [{"type": "text", "text": text}]}
    update(chat_id, active_run_id=None, messages=chat_of(chat_id)["messages"] + [msg])
    yield "data: [DONE]\n\n"


@app.get("/api/chats")
async def chats() -> dict[str, Any]:
    items = [
        {
            "id": k,
            "title": v["title"] or "New session",
            "updated_ms": v.get("updated_ms", 0),
            "active": v["active_run_id"] is not None,
        }
        for k, v in load().items()
    ]
    return {"chats": sorted(items, key=lambda c: -c["updated_ms"])}


@app.get("/api/chats/{chat_id}")
async def read_chat(chat_id: str) -> dict[str, Any]:
    c = chat_of(chat_id)
    return {
        "id": chat_id,
        "title": c["title"],
        "messages": c["messages"],
        "active": c["active_run_id"] is not None,
    }


@app.post("/api/chat")
async def send(request: Request) -> Response:
    body = await request.json()
    chat_id, message = body["id"], body["message"]
    text = "".join(p.get("text", "") for p in message.get("parts", []) if p.get("type") == "text")
    r = await client.post(f"/api/chats/{chat_id}/runs", json={"q": text})
    if r.status_code != 202:
        return JSONResponse({"error": r.text}, status_code=r.status_code)
    run_id = r.json()["run_id"]
    c = chat_of(chat_id)
    update(chat_id, title=c["title"] or text[:60], messages=c["messages"] + [message], active_run_id=run_id)
    return StreamingResponse(ui_stream(chat_id, run_id), media_type="text/event-stream", headers=UI_HEADERS)


@app.get("/api/chat/{chat_id}/stream")
async def resume(chat_id: str) -> Response:
    run_id = chat_of(chat_id)["active_run_id"]
    if run_id is None:
        return Response(status_code=204)
    return StreamingResponse(ui_stream(chat_id, run_id), media_type="text/event-stream", headers=UI_HEADERS)


@app.post("/api/chat/{chat_id}/stop")
async def stop(chat_id: str) -> Response:
    run_id = chat_of(chat_id)["active_run_id"]
    if run_id is None:
        return Response(status_code=204)
    r = await client.post(f"/api/runs/{run_id}/cancel")
    return JSONResponse(r.json() if r.content else {}, status_code=r.status_code)


if __name__ == "__main__":
    print(f"BFF on http://127.0.0.1:8766 -> {ALB}", flush=True)
    uvicorn.run(app, host="127.0.0.1", port=8766, log_level="warning")
