"""HTTP adapter (FastAPI). Parses requests into domain types, calls the application, maps domain
errors to status codes. No business rules here.

  POST /api/chats/{chat_id}/runs      start a run on a chat              -> 202 {run_id, chat_id}
  GET  /api/runs/{run_id}/stream      SSE tail of the run log (?after=N) -> 200 text/event-stream
  POST /api/runs/{run_id}/cancel      request cancel                     -> 202
  POST /api/runs/{run_id}/input       steer with new user input          -> 202
  POST /events                        worker entry (Lambda async invoke via the Web Adapter)

Owner: the `x-owner` header stands in for your auth layer, which is out of scope here.
"""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import Annotated, Any

from fastapi import FastAPI, Header, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from agent_runs.application.reader import tail
from agent_runs.application.stores import Stores
from agent_runs.application.worker import InvalidJob, Invoker, WorkerJob
from agent_runs.config import Settings
from agent_runs.shared.errors import AlreadyExists, Conflict, DomainError, Forbidden, NotFound
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId

_STATUS: Mapping[type[DomainError], int] = {NotFound: 404, Forbidden: 403, Conflict: 409, AlreadyExists: 409}


class StartRun(BaseModel):
    q: str = Field(min_length=1, max_length=20_000)
    test_crash_after_s: int | None = Field(default=None, ge=1)


class SteerInput(BaseModel):
    text: str = Field(min_length=1, max_length=20_000)


class Unauthenticated(Exception): ...


def _owner(x_owner: str | None) -> OwnerId:
    if not x_owner:
        raise Unauthenticated
    return OwnerId(x_owner)


OwnerHeader = Annotated[str | None, Header(alias="x-owner")]


def create_app(
    *,
    stores: Stores,
    settings: Settings,
    invoke: Invoker,
    new_conversation: Callable[[], Awaitable[ConversationId]],
    handle_job: Callable[[Mapping[str, Any]], Awaitable[Mapping[str, Any]]],
) -> FastAPI:
    app = FastAPI()

    @app.exception_handler(Unauthenticated)
    async def _unauth(_: Request, __: Exception) -> JSONResponse:
        return JSONResponse({"error": "no owner"}, status_code=401)

    @app.exception_handler(InvalidJob)
    async def _bad_job(_: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"error": str(exc)}, status_code=400)

    @app.exception_handler(DomainError)
    async def _domain(_: Request, exc: Exception) -> JSONResponse:
        status = next((code for cls, code in _STATUS.items() if isinstance(exc, cls)), 500)
        return JSONResponse({"error": str(exc) or type(exc).__name__}, status_code=status)

    @app.post("/api/chats/{chat_id}/runs", status_code=202)
    async def start_run(chat_id: str, body: StartRun, x_owner: OwnerHeader = None) -> dict[str, str]:
        owner, chat = _owner(x_owner), ChatId(chat_id)
        try:
            await stores.chats.get(owner, chat)  # Forbidden for another owner's chat
        except NotFound:  # first message: one OpenAI conversation per chat, created once
            with contextlib.suppress(AlreadyExists):  # a concurrent first message won the race
                await stores.chats.create(owner, chat, await new_conversation())
        run_id = RunId(uuid.uuid4().hex[:12])
        await stores.chats.claim(owner, chat, run_id, lease_s=settings.chat_lease_s)
        await stores.runs.create(owner, run_id, chat, body.q)
        crash = body.test_crash_after_s if settings.test_hooks else None
        await invoke(WorkerJob("start", run_id, owner, crash_after_s=crash))
        return {"run_id": run_id, "chat_id": chat}

    @app.post("/api/runs/{run_id}/cancel", status_code=202)
    async def cancel(run_id: str, x_owner: OwnerHeader = None) -> dict[str, str]:
        await stores.runs.request_cancel(_owner(x_owner), RunId(run_id))
        return {"run_id": run_id, "cancel": "requested"}

    @app.post("/api/runs/{run_id}/input", status_code=202)
    async def steer(run_id: str, body: SteerInput, x_owner: OwnerHeader = None) -> dict[str, str]:
        await stores.runs.queue_input(_owner(x_owner), RunId(run_id), body.text)
        return {"run_id": run_id, "input": "queued"}

    @app.get("/api/runs/{run_id}/stream")
    async def stream(
        run_id: str, request: Request, after: Annotated[int, Query(ge=0)] = 0, x_owner: OwnerHeader = None
    ) -> StreamingResponse:
        run = await stores.runs.get(_owner(x_owner), RunId(run_id))  # 401/403/404 before streaming starts
        frames = tail(stores, settings, run, after, is_disconnected=request.is_disconnected)
        return StreamingResponse(
            frames, media_type="text/event-stream", headers={"Cache-Control": "no-cache"}
        )

    @app.post("/events")
    async def events(payload: dict[str, Any]) -> Mapping[str, Any]:
        return await handle_job(payload)

    return app
