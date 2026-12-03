"""HTTP adapter (FastAPI). Parses requests into domain types, calls the application, maps domain
errors to status codes. No business rules here.

  POST /api/chats/{chat_id}/runs      start a run on a chat              -> 202 {run_id, chat_id}, 429 when
                                                                            the owner has MAX_ACTIVE_RUNS live
  GET  /api/runs/{run_id}             status, reaps a stalled run        -> 200 {run_id, status, last_seq}
  GET  /api/runs/{run_id}/events      the same log as JSON (?after=N)    -> 200 {status, events: [{seq, ...}]}
                                      for a viewer the stream function refuses (reserved concurrency full)
  GET  /api/runs/{run_id}/stream      SSE tail of the run log (?after=N) -> 200 text/event-stream; ends with
                                      an `idle` frame after IDLE_CLOSE_S without events (poll status, then
                                      stream again from the last id). Served by its own function on AWS.
  POST /api/runs/{run_id}/cancel      request cancel                     -> 202
  POST /api/runs/{run_id}/input       steer a live run, or answer an ended -> 202 {run_id, input: queued |
                                      one (starts the next run on its chat)          new_run}

The worker is a separate app on a separate function (create_worker_app): POST /events, the SQS
event via the Web Adapter. No API Gateway route reaches it, so no client can run a job.

Owner: the `x-owner` header stands in for your auth layer, which is out of scope here.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from typing import Annotated, Any

from fastapi import FastAPI, Header, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from agent_runs.application.lifecycle import Lifecycle
from agent_runs.application.reader import tail
from agent_runs.application.stores import Stores
from agent_runs.application.worker_job import InvalidJob, Invoker
from agent_runs.config import Settings
from agent_runs.run_log.events import to_wire
from agent_runs.runs.model import InvalidTransition
from agent_runs.shared.errors import AlreadyExists, Conflict, DomainError, Forbidden, NotFound, Overloaded
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId

_STATUS: Mapping[type[DomainError], int] = {
    NotFound: 404,
    Forbidden: 403,
    Conflict: 409,
    AlreadyExists: 409,
    Overloaded: 429,
}
RETRY_AFTER_S = "5"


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
) -> FastAPI:
    app = FastAPI()
    life = Lifecycle(stores, settings, invoke)

    @app.exception_handler(Unauthenticated)
    async def _unauth(_: Request, __: Exception) -> JSONResponse:
        return JSONResponse({"error": "no owner"}, status_code=401)

    @app.exception_handler(DomainError)
    async def _domain(_: Request, exc: Exception) -> JSONResponse:
        status = next((code for cls, code in _STATUS.items() if isinstance(exc, cls)), 500)
        headers = {"Retry-After": RETRY_AFTER_S} if status == 429 else None
        return JSONResponse({"error": str(exc) or type(exc).__name__}, status_code=status, headers=headers)

    async def start(owner: OwnerId, chat: ChatId, q: str, crash: int | None = None) -> RunId:
        return await life.start(owner, chat, q, new_conversation=new_conversation, crash_after_s=crash)

    @app.post("/api/chats/{chat_id}/runs", status_code=202)
    async def start_run(chat_id: str, body: StartRun, x_owner: OwnerHeader = None) -> dict[str, str]:
        crash = body.test_crash_after_s if settings.test_hooks else None
        run_id = await start(_owner(x_owner), ChatId(chat_id), body.q, crash)
        return {"run_id": run_id, "chat_id": chat_id}

    @app.post("/api/runs/{run_id}/cancel", status_code=202)
    async def cancel(run_id: str, x_owner: OwnerHeader = None) -> dict[str, str]:
        await life.cancel(_owner(x_owner), RunId(run_id))
        return {"run_id": run_id, "cancel": "requested"}

    @app.post("/api/runs/{run_id}/input", status_code=202)
    async def steer(run_id: str, body: SteerInput, x_owner: OwnerHeader = None) -> dict[str, str]:
        """Input for a live run steers it. Input for a run that already ended (the agent asked a
        question, the user answers) starts the next run on the same chat, which keeps the context
        through the chat's conversation; the reply names the run to stream."""
        owner = _owner(x_owner)
        await life.reap(await stores.runs.get(owner, RunId(run_id)))  # a dead worker's run ends here
        try:
            await stores.runs.queue_input(owner, RunId(run_id), body.text)
            return {"run_id": run_id, "input": "queued"}
        except InvalidTransition:
            ended = await stores.runs.get(owner, RunId(run_id))
            new_id = await start(owner, ended.chat_id, body.text)
            return {"run_id": new_id, "chat_id": ended.chat_id, "input": "new_run"}

    @app.get("/api/runs/{run_id}")
    async def status(run_id: str, x_owner: OwnerHeader = None) -> dict[str, Any]:
        """What a client polls while no stream is open: a run with nobody watching still gets
        reaped here when it stalls."""
        owner = _owner(x_owner)
        run = await stores.runs.get(owner, RunId(run_id))
        if not run.status.is_terminal and await life.reap(run):
            run = await stores.runs.get(owner, RunId(run_id))
        return {
            "run_id": run_id,
            "status": run.status.value,
            "last_seq": await stores.log.last_seq(run.run_id),
        }

    @app.get("/api/runs/{run_id}/events")
    async def events(
        run_id: str, after: Annotated[int, Query(ge=0)] = 0, x_owner: OwnerHeader = None
    ) -> dict[str, Any]:
        run = await stores.runs.get(_owner(x_owner), RunId(run_id))
        logged = await stores.log.read(run.run_id, after)
        return {
            "status": run.status.value,
            "events": [{"seq": seq, **json.loads(to_wire(e))} for seq, e in logged],
        }

    @app.get("/api/runs/{run_id}/stream")
    async def stream(
        run_id: str, request: Request, after: Annotated[int, Query(ge=0)] = 0, x_owner: OwnerHeader = None
    ) -> StreamingResponse:
        run = await stores.runs.get(_owner(x_owner), RunId(run_id))  # 401/403/404 before streaming starts
        frames = tail(life, settings, run, after, is_disconnected=request.is_disconnected)
        return StreamingResponse(
            frames, media_type="text/event-stream", headers={"Cache-Control": "no-cache"}
        )

    return app


def create_worker_app(handle_job: Callable[[Mapping[str, Any]], Awaitable[Mapping[str, Any]]]) -> FastAPI:
    """The worker function's only route. The event source mapping uses batch size 1. A worker that
    crashes or times out fails the record and SQS delivers it again, up to maxReceiveCount; the run
    accepts a message only at the hop it names, so a redelivery never reruns the agent. Malformed
    records get 400."""
    app = FastAPI()

    @app.exception_handler(InvalidJob)
    async def _bad_job(_: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"error": str(exc)}, status_code=400)

    @app.post("/events")
    async def events(event: dict[str, Any]) -> Mapping[str, Any]:
        records = event.get("Records")
        if not isinstance(records, list) or len(records) != 1:
            raise InvalidJob("expected an SQS event with exactly one record")
        try:
            body = json.loads(records[0]["body"])
        except (KeyError, TypeError, ValueError) as e:
            raise InvalidJob(f"unreadable SQS record: {e}") from e
        return await handle_job(body)

    return app
