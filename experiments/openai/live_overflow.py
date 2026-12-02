"""Overflow gpt-6-luna's 922K input limit and compare truncation=disabled vs auto (one request each)."""
import asyncio, time
from openai import AsyncOpenAI
import openai_key

SENT = "Weather log entry: the sky over the harbour was grey and the wind came from the west. "
Q = "What is my name? Answer with one word, or UNKNOWN if you don't know."

def user(text):
    return {"type": "message", "role": "user", "content": [{"type": "input_text", "text": text}]}

async def build(c, chunk, n):
    conv = (await c.conversations.create(items=[user("My name is Ivo. Remember my name.")])).id
    for i in range(0, n, 10):
        await c.conversations.items.create(conv, items=[user(chunk)] * min(10, n - i))
    return conv

async def main():
    c = AsyncOpenAI(max_retries=0, timeout=900)
    chunk = SENT * 9_000
    tok = (await c.responses.input_tokens.count(model="gpt-6-luna", input=chunk)).input_tokens
    n = 6                                    # 6 x 171K + name ~ 1.03M > 922K
    for mode in ["disabled", "auto"]:
        conv = await build(c, chunk, n)
        total = (await c.responses.input_tokens.count(model="gpt-6-luna", conversation=conv, input=Q)).input_tokens
        t = time.time()
        try:
            for attempt in range(12):
                try:
                    r = await c.responses.create(model="gpt-6-luna", conversation=conv, input=Q,
                                                 instructions="Be brief.", truncation=mode)
                    break
                except Exception as e:
                    if "Another process is currently operating" not in str(e):
                        raise
                    print(f"  {mode}: conversation busy, retry {attempt+1}", flush=True)
                    await asyncio.sleep(5)
            else:
                raise RuntimeError("conversation stayed locked for 60 s")
            print(f"truncation={mode}: {total:,} tokens -> OK {r.output_text!r}, "
                  f"billed input={r.usage.input_tokens:,}, {time.time()-t:.0f}s")
        except Exception as e:
            print(f"truncation={mode}: {total:,} tokens -> {type(e).__name__}: {str(e)[:200]}")
        await c.conversations.delete(conv)

openai_key.load(); asyncio.run(main())
