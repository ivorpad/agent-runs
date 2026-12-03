"""Composition root for both Lambdas (run by uvicorn behind the Lambda Web Adapter):
`python -m uvicorn agent_runs.main:app`. APP_ROLE=api serves the HTTP API; APP_ROLE=worker serves
only POST /events for the SQS event source mapping. Builds the real clients and wires the modules.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping
from typing import Any

import boto3
from agents import set_default_openai_client
from openai import AsyncOpenAI

from agent_runs.adapters.agent import build_agent
from agent_runs.adapters.conversations import closer
from agent_runs.adapters.http import create_app, create_worker_app
from agent_runs.application.stores import Stores
from agent_runs.application.worker import Worker, WorkerJob
from agent_runs.config import Settings
from agent_runs.shared.ids import ConversationId

settings = Settings.from_env(os.environ)
_sqs = boto3.client("sqs")
_openai = AsyncOpenAI(
    api_key=boto3.client("secretsmanager").get_secret_value(SecretId=settings.openai_secret)["SecretString"],
    max_retries=0,  # CONVERSATION_RETRY on the agent is the only retry layer
)
set_default_openai_client(_openai)
stores = Stores.for_table(boto3.resource("dynamodb").Table(settings.table), ttl_s=settings.ttl_s)


async def enqueue(job: WorkerJob) -> None:
    """Queue a job for the worker; the event source mapping delivers it to POST /events."""
    await asyncio.to_thread(
        _sqs.send_message, QueueUrl=settings.queue_url, MessageBody=json.dumps(job.to_payload())
    )


async def new_conversation() -> ConversationId:
    return ConversationId((await _openai.conversations.create()).id)


worker = Worker(
    stores=stores, agent=build_agent(), settings=settings, invoke=enqueue, close_orphan_calls=closer(_openai)
)


async def handle_job(payload: Mapping[str, Any]) -> Mapping[str, Any]:
    if settings.test_hooks and payload.get("kind") == "test_poison":
        os._exit(1)  # a crash the queue's redrive policy must move to the DLQ
    job = WorkerJob.from_payload(payload)
    crash = None
    if settings.test_hooks and job.crash_after_s and job.kind == "start":  # killed-worker test
        crash = asyncio.get_running_loop().call_later(job.crash_after_s, os._exit, 1)
    try:
        status = await worker.run(job)
    finally:
        # Only the delivery that runs the agent dies: a redelivery returns at once (take refuses it)
        # and must not take down the other runs in this process 3 s later.
        if crash:
            crash.cancel()
    return {"run_id": job.run_id, "status": status.value}


role = os.environ.get("APP_ROLE", "api")
if role == "worker":
    app = create_worker_app(handle_job)
elif role == "api":
    app = create_app(
        stores=stores,
        settings=settings,
        invoke=enqueue,
        new_conversation=new_conversation,
    )
else:
    raise RuntimeError(f"APP_ROLE must be api or worker, not {role!r}")
