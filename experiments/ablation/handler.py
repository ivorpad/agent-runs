"""LLM-integration Lambda for the once-only ablation.

event: {"action": "start" | "resume", "mode": "once" | "none", "run_id", "chat_id",
        "crash_after_tool": bool}
A stand-in payment provider counts calls in DynamoDB (provider#<run_id>), so a repeated
refund is visible. crash_after_tool kills the process after the provider call and before
the checkpoint is saved: a real Lambda crash, not an exception.
"""
import asyncio
import os

import boto3
from openai import AsyncOpenAI

from agents import (Agent, ModelSettings, RunContextWrapper, Runner, function_tool,
                    set_default_openai_client)
from agent_runs.adapters.agent import CONVERSATION_RETRY
from agent_runs.application.stores import Stores
from agent_runs.runs.model import RunStatus
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId

TABLE = boto3.resource("dynamodb").Table(os.environ["TABLE"])
STORES = Stores.for_table(TABLE)
OWNER = OwnerId("u1")
_key = boto3.client("secretsmanager").get_secret_value(SecretId=os.environ["OPENAI_SECRET"])["SecretString"]
OAI = AsyncOpenAI(api_key=_key, max_retries=0)
set_default_openai_client(OAI)


async def provider_refund(run_id: str, order_id: str) -> str:
    r = await asyncio.to_thread(
        TABLE.update_item, Key={"PK": f"provider#{run_id}", "SK": order_id},
        UpdateExpression="ADD calls :one", ExpressionAttributeValues={":one": 1}, ReturnValues="UPDATED_NEW")
    return f"order {order_id} refunded (provider call #{int(r['Attributes']['calls'])})"


@function_tool(needs_approval=True)
async def refund(ctx: RunContextWrapper[dict], order_id: str) -> str:
    """Refund an order. Requires approval."""
    c = ctx.context
    if c["mode"] == "once":
        result = await STORES.actions.once(OWNER, c["run_id"], "refund", {"order_id": order_id},
                                  lambda key: provider_refund(c["run_id"], order_id))
    else:
        result = await provider_refund(c["run_id"], order_id)
    if c.get("crash_after_tool"):
        print("CRASH: exiting after provider call, before checkpoint", flush=True)
        os._exit(1)
    return result


AGENT = Agent(name="ops", model="gpt-6-luna", instructions="Use tools. Be brief.", tools=[refund],
              model_settings=ModelSettings(truncation="auto", retry=CONVERSATION_RETRY))


async def main(e: dict) -> dict:
    run_id, chat_id = RunId(e["run_id"]), ChatId(e["chat_id"])
    ctx = {"mode": e["mode"], "run_id": run_id, "crash_after_tool": e.get("crash_after_tool", False)}
    if e["action"] == "start":
        await STORES.chats.create(OWNER, chat_id, ConversationId((await OAI.conversations.create()).id))
        conv = (await STORES.chats.claim(OWNER, chat_id, run_id, lease_s=900)).conversation_id
        await STORES.runs.create(OWNER, run_id, chat_id, "Refund order A1.")
        await STORES.runs.transition(OWNER, run_id, RunStatus.RUNNING)
        r = await Runner.run(AGENT, "Refund order A1.", conversation_id=conv, context=ctx)
        if not r.interruptions:
            return {"error": "expected approval pause", "output": r.final_output}
        await STORES.checkpoints.save(OWNER, run_id, r.to_state(), 0)
        return {"status": "paused_approval"}

    conv = (await STORES.chats.claim(OWNER, chat_id, run_id, lease_s=900)).conversation_id
    state = await STORES.checkpoints.load(OWNER, run_id, AGENT, context=ctx)
    for it in state.get_interruptions():
        state.approve(it)
    r = await Runner.run(AGENT, state, conversation_id=conv)
    await STORES.runs.transition(OWNER, run_id, RunStatus.COMPLETED)
    await STORES.chats.release(chat_id, run_id)
    return {"status": "completed", "output": r.final_output}


# One loop per container: asyncio.run() closes its loop after each invocation, and the
# module-level OpenAI client's connections stay bound to it ("Event loop is closed" when warm).
LOOP = asyncio.new_event_loop()


def handler(event, _context):
    return LOOP.run_until_complete(main(event))
