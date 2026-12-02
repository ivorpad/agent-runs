"""OpenAI keeps the conversation; we store only an id. Live against gpt-6-luna."""
import asyncio

from openai import AsyncOpenAI

import openai_key
from agents import Agent, Runner, set_tracing_disabled

MODEL = "gpt-6-luna"


async def main():
    agent = Agent(name="chat", model=MODEL, instructions="Be brief.")

    print("== A. conversation_id: one id per chat, reused by every run ==")
    conv = await AsyncOpenAI().conversations.create()          # store conv.id on the chat item
    r1 = await Runner.run(agent, "My name is Ivo.", conversation_id=conv.id)
    # next run = another Lambda: only the id comes from DynamoDB
    r2 = await Runner.run(agent, "What is my name? One word.", conversation_id=conv.id)
    print("turn 1:", r1.final_output, "| turn 2:", r2.final_output)
    assert "ivo" in r2.final_output.lower()

    print("\n== B. previous_response_id: each run stores its last response id ==")
    r1 = await Runner.run(agent, "My favourite colour is teal.")
    rid = r1.last_response_id                                   # store on run#<run_id>
    r2 = await Runner.run(agent, "What is my favourite colour? One word.", previous_response_id=rid)
    print("turn 1:", r1.final_output, "| turn 2:", r2.final_output, "| ids:", rid[:12], "->", r2.last_response_id[:12])
    assert "teal" in r2.final_output.lower()

    print("\n== C. streamed run with conversation_id (what the LLM Lambda does) ==")
    rs = Runner.run_streamed(agent, "And what was my name again?", conversation_id=conv.id)
    async for _ in rs.stream_events():
        pass
    print("streamed:", rs.final_output)
    assert "ivo" in rs.final_output.lower()
    await AsyncOpenAI().conversations.delete(conv.id)


if __name__ == "__main__":
    openai_key.load()
    set_tracing_disabled(True)
    asyncio.run(main())
    print("\nALL OK")
