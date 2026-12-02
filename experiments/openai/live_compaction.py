import asyncio
from openai import AsyncOpenAI
import openai_key
from agents import Agent, ModelSettings, Runner, set_tracing_disabled

async def main():
    agent = Agent(name="chat", model="gpt-6-luna", instructions="Be brief.",
                  model_settings=ModelSettings(context_management=[{"type": "compaction", "compact_threshold": 1000}]))
    conv = (await AsyncOpenAI().conversations.create()).id
    await Runner.run(agent, "My name is Ivo. Remember it. " + "Filler text about the weather. " * 120, conversation_id=conv)
    for q in ["Write two sentences about teal.", "Write two sentences about DPD.", "What is my name? One word."]:
        r = await Runner.run(agent, q, conversation_id=conv)
        u = r.context_wrapper.usage
        print(f"{q[:30]:32} -> {r.final_output[:60]!r} | input_tokens={u.input_tokens}")
    items = (await AsyncOpenAI().conversations.items.list(conv, limit=100, order="asc")).data
    print("item types:", [i.type for i in items])
    await AsyncOpenAI().conversations.delete(conv)

openai_key.load(); set_tracing_disabled(True); asyncio.run(main())
