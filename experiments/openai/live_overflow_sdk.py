import asyncio
from openai import AsyncOpenAI
import openai_key
from agents import Agent, ModelSettings, Runner, RunConfig, set_tracing_disabled

SENT = "Weather log entry: the sky over the harbour was grey and the wind came from the west. "
chunk = SENT * 9_000
def user(t): return {"type": "message", "role": "user", "content": [{"type": "input_text", "text": t}]}

async def main():
    c = AsyncOpenAI()
    conv = (await c.conversations.create()).id
    agent = Agent(name="chat", model="gpt-6-luna", instructions="Be brief.",
                  model_settings=ModelSettings(truncation="auto"))
    r = await Runner.run(agent, [user("My name is Ivo. Remember my name.")] + [user(chunk)] * 4 + [user("Reply OK.")], conversation_id=conv)
    print("turn 1:", r.final_output, r.context_wrapper.usage.input_tokens)
    r = await Runner.run(agent, [user(chunk)] * 2 + [user("What is my name? One word, or UNKNOWN.")], conversation_id=conv)
    print("turn 2 (over the limit):", r.final_output, r.context_wrapper.usage.input_tokens)
    await c.conversations.delete(conv)

openai_key.load(); set_tracing_disabled(True); asyncio.run(main())
