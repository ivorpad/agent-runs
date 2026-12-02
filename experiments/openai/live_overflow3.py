import asyncio, time
from openai import AsyncOpenAI
import openai_key

SENT = "Weather log entry: the sky over the harbour was grey and the wind came from the west. "
Q = "What is my name? Answer with one word, or UNKNOWN if you don't know."
def user(t): return {"type": "message", "role": "user", "content": [{"type": "input_text", "text": t}]}

async def create(c, label, **kw):
    t = time.time()
    for attempt in range(6):
        try:
            r = await c.responses.create(model="gpt-6-luna", instructions="Be brief.", **kw)
            print(f"{label}: OK {r.output_text[:40]!r} billed_input={r.usage.input_tokens:,} {time.time()-t:.0f}s", flush=True)
            return r
        except Exception as e:
            msg = str(e)
            if "Another process" in msg and attempt < 5:
                await asyncio.sleep(10); continue
            print(f"{label}: {type(e).__name__}: {msg[:200]}", flush=True); return None

async def main():
    c = AsyncOpenAI(max_retries=0, timeout=900)
    chunk = SENT * 9_000                                             # ~171K tokens
    first = [user("My name is Ivo. Remember my name.")] + [user(chunk)] * 4 + [user("Reply OK.")]
    more = [user(chunk)] * 2 + [user(Q)]                             # pushes total to ~1.03M

    print("(c) previous_response_id chain")
    r1 = await create(c, "  turn 1 (~690K)", input=first, truncation="auto")
    if r1:
        await create(c, "  turn 2 auto (~1.03M)", input=more, previous_response_id=r1.id, truncation="auto")

    print("(d) conversation grown through responses")
    conv = (await c.conversations.create()).id
    r1 = await create(c, "  turn 1 (~690K)", conversation=conv, input=first, truncation="auto")
    if r1:
        await create(c, "  turn 2 auto (~1.03M)", conversation=conv, input=more, truncation="auto")
    await c.conversations.delete(conv)

openai_key.load(); asyncio.run(main())
