"""Composition root for the Lambda (run by uvicorn behind the Lambda Web Adapter):
`python -m uvicorn agent_runs.main:app`. Builds the real clients and wires the modules together.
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
from agent_runs.adapters.http import create_app
from agent_runs.application.stores import Stores
from agent_runs.application.worker import Worker, WorkerJob
from agent_runs.config import Settings
from agent_runs.shared.ids import ConversationId

settings = Settings.from_env(os.environ)
_lambda = boto3.client("lambda")
_openai = AsyncOpenAI(
    api_key=boto3.client("secretsmanager").get_secret_value(SecretId=settings.openai_secret)["SecretString"],
    max_retries=0,  # CONVERSATION_RETRY on the agent is the only retry layer
)
set_default_openai_client(_openai)
stores = Stores.for_table(boto3.resource("dynamodb").Table(settings.table), ttl_s=settings.ttl_s)


async def invoke_async(job: WorkerJob) -> None:
    """Lambda async invoke of this same function; the Web Adapter delivers it to POST /events."""
    await asyncio.to_thread(
        _lambda.invoke,
        FunctionName=settings.function_name,
        InvocationType="Event",
        Payload=json.dumps(job.to_payload()).encode(),
    )


async def new_conversation() -> ConversationId:
    return ConversationId((await _openai.conversations.create()).id)


worker = Worker(stores=stores, agent=build_agent(), settings=settings, invoke=invoke_async)


async def handle_job(payload: Mapping[str, Any]) -> Mapping[str, Any]:
    if settings.test_hooks and payload.get("kind") == "test_poison":
        os._exit(1)  # a crash the async-invoke DLQ must catch
    job = WorkerJob.from_payload(payload)
    if settings.test_hooks and job.crash_after_s and job.kind == "start":
        asyncio.get_running_loop().call_later(job.crash_after_s, os._exit, 1)  # killed-worker test
    status = await worker.run(job)
    return {"run_id": job.run_id, "status": status.value}


app = create_app(
    stores=stores,
    settings=settings,
    invoke=invoke_async,
    new_conversation=new_conversation,
    handle_job=handle_job,
)
