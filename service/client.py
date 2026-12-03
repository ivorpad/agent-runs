"""The HTTP client contract for agent-runs (README Step 2), shared by service/verify.py and the local
verification journeys (.claude/skills/verify-agent-runs).

Target: AGENT_RUNS_BASE (e.g. http://127.0.0.1:8781, a local instance), else service/outputs.json
(the deployed ALB, /prod, with the x-apigw-api-id header the VPC endpoint needs).
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

TERMINAL_EVENTS = ("done", "error", "cancelled")
TERMINAL_STATUS = ("completed", "cancelled", "failed")
REFUSED = (429, 500, 502, 503, 504)  # a stream the stream function could not take


@dataclass
class Client:
    base: str
    headers: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls) -> Client:
        if base := os.environ.get("AGENT_RUNS_BASE"):
            return cls(base.rstrip("/"))
        out = {o["OutputKey"]: o["OutputValue"] for o in json.loads(Path("service/outputs.json").read_text())}
        return cls(f"http://{out['AlbDns']}/prod", {"x-apigw-api-id": out["ApiId"]})

    def req(
        self, method: str, path: str, owner: str | None, body: Any = None, timeout: float = 30
    ) -> tuple[int, Any]:
        """One request. owner=None sends no x-owner (the 401 case). Returns (status, parsed JSON)."""
        h = {**self.headers, "Content-Type": "application/json"}
        if owner:
            h["x-owner"] = owner
        data = json.dumps(body).encode() if body is not None else None
        r = urllib.request.Request(self.base + path, method=method, headers=h, data=data)
        try:
            with urllib.request.urlopen(r, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw or b"{}")
            except ValueError:
                return e.code, {"raw": raw.decode(errors="replace")[:300]}

    def stream_once(self, run_id: str, owner: str, after: int = 0) -> tuple[int, list[tuple[float, str]]]:
        """One stream request, unfollowed: (HTTP status, raw lines with arrival seconds)."""
        h = {**self.headers, "x-owner": owner}
        r = urllib.request.Request(f"{self.base}/api/runs/{run_id}/stream?after={after}", headers=h)
        t0, lines = time.time(), []
        try:
            with urllib.request.urlopen(r, timeout=900) as resp:
                for raw in resp:
                    s = raw.decode().rstrip("\n")
                    if s:
                        lines.append((round(time.time() - t0, 2), s))
                return resp.status, lines
        except urllib.error.HTTPError as e:
            return e.code, [(round(time.time() - t0, 2), e.read().decode(errors="replace")[:300])]

    def stream(
        self,
        run_id: str,
        owner: str,
        after: int = 0,
        on_event: Callable[[dict[str, Any]], None] | None = None,
        timeout_s: float = 600,
    ) -> tuple[list[tuple[float, str]], list[dict[str, Any]]]:
        """Follow a run to its terminal event the way a client must: stream; on `idle`, poll status
        until the run has new events or has ended, then stream again from the last id; when the
        stream is refused, read GET /events. on_event fires as each event arrives. Returns (every raw
        line with seconds since the call, the log's events in order). Idle frames, refusals and
        polls stay in lines, not in events."""
        t0, lines, events = time.time(), [], []

        def got(e: dict[str, Any]) -> bool:
            events.append(e)
            if on_event:
                on_event(e)
            return e["type"] in TERMINAL_EVENTS

        while time.time() - t0 < timeout_s:
            h = {**self.headers, "x-owner": owner}
            r = urllib.request.Request(f"{self.base}/api/runs/{run_id}/stream?after={after}", headers=h)
            idle = None
            try:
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
                            elif got(e):
                                return lines, events
            except urllib.error.HTTPError as err:
                if err.code not in REFUSED:
                    raise
                lines.append((round(time.time() - t0, 2), f"refused {err.code}"))
                _, body = self.req("GET", f"/api/runs/{run_id}/events?after={after}", owner)
                for e in body.get("events", []):
                    after = e.pop("seq")
                    if got(e):
                        return lines, events
                time.sleep(1)
                continue
            if idle is None:
                continue  # stream cap or a dropped connection: reconnect from the last id
            while time.time() - t0 < timeout_s:
                time.sleep(idle["poll_after_ms"] / 1000)
                _, st = self.req("GET", f"/api/runs/{run_id}", owner)
                lines.append(
                    (round(time.time() - t0, 2), f"poll {st.get('status')} last_seq={st.get('last_seq')}")
                )
                if st["last_seq"] > after or st["status"] in TERMINAL_STATUS:
                    break
        raise TimeoutError(f"run {run_id} not finished after {timeout_s}s")


def text_of(events: list[dict[str, Any]]) -> str:
    return "".join(e.get("delta", "") for e in events if e["type"] == "text")
