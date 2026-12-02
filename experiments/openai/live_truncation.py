import asyncio
from openai import AsyncOpenAI
import openai_key
from agents import Agent, ModelSettings, Runner, set_tracing_disabled

async def main():
    agent = Agent(name="chat", model="gpt-6-luna", instructions="Be brief.",
                  model_settings=ModelSettings(truncation="auto"))
    conv = (await AsyncOpenAI().conversations.create()).id
    await Runner.run(agent, "My name is Ivo.", conversation_id=conv)
    r = await Runner.run(agent, "What is my name? One word.", conversation_id=conv)
    resp = await AsyncOpenAI().responses.retrieve(r.last_response_id)
    print("answer:", r.final_output, "| response.truncation =", resp.truncation)
    assert resp.truncation == "auto"
    await AsyncOpenAI().conversations.delete(conv)

openai_key.load(); set_tracing_disabled(True); asyncio.run(main())
