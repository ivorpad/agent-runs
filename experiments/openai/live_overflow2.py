import asyncio, time
from openai import AsyncOpenAI
import openai_key

SENT = "Weather log entry: the sky over the harbour was grey and the wind came from the west. "
Q = "What is my name? Answer with one word, or UNKNOWN if you don't know."
def user(t): return {"type": "message", "role": "user", "content": [{"type": "input_text", "text": t}]}

async def ask(c, label, **kw):
    t = time.time()
    try:
        r = await c.responses.create(model="gpt-6-luna", instructions="Be brief.", **kw)
        print(f"{label}: OK {r.output_text!r} billed_input={r.usage.input_tokens:,} truncation={r.truncation} {time.time()-t:.0f}s", flush=True)
    except Exception as e:
        print(f"{label}: {type(e).__name__}: {str(e)[:220]}", flush=True)

async def main():
    c = AsyncOpenAI(max_retries=0, timeout=900)
    chunk = SENT * 9_000                                     # ~171K tokens
    over = [user("My name is Ivo. Remember my name.")] + [user(chunk)] * 6 + [user(Q)]   # ~1.03M
    print("(a) input array, ~1.03M tokens")
    await ask(c, "  disabled", input=over, truncation="disabled", store=False)
    await ask(c, "  auto    ", input=over, truncation="auto", store=False)

    print("(b) conversation under the limit, ~690K tokens")
    conv = (await c.conversations.create(items=[user("My name is Ivo. Remember my name.")])).id
    await c.conversations.items.create(conv, items=[user(chunk)] * 4)
    await ask(c, "  auto    ", conversation=conv, input=Q, truncation="auto")
    await c.conversations.delete(conv)

openai_key.load(); asyncio.run(main())
