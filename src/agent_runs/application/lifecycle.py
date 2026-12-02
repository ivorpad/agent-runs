"""Ending a run, shared by the worker (normal end) and the reader (lost worker)."""

from __future__ import annotations

from agent_runs.application.policy import Finish
from agent_runs.application.stores import Stores
from agent_runs.runs.model import Run


async def finish(stores: Stores, run: Run, outcome: Finish) -> None:
    """Status, then chat release, then the terminal event. A client that sends its next message the
    moment it sees the event must find the chat free (verified race on AWS)."""
    await stores.runs.transition(run.owner, run.run_id, outcome.status)
    await stores.chats.release(run.chat_id, run.run_id)
    await stores.log.append(run.run_id, [outcome.event])
