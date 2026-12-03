# Demo chat

A chat UI for a deployed stack, so you can watch a run survive a refresh. `web/` is a Vite app using `useChat` from the Vercel AI SDK with `resume: true`. `bff.py` serves the four routes the app calls and translates between it and the service:

| App calls | BFF does |
|---|---|
| `POST /api/chat {id, message}` | `POST /api/chats/{id}/runs`, then streams the run |
| `GET /api/chat/{id}/stream` (on page load) | 204 when no run is active, else replays the active run from seq 0 |
| `GET /api/chats`, `GET /api/chats/{id}` | sidebar and saved messages, kept in `demo/.state.json` |
| `POST /api/chat/{id}/stop` (Stop button) | `POST /api/runs/{run_id}/cancel` |

Run events map to the AI SDK UI message stream: `text` to text parts, `tool_called`, `tool_output` and `continued` to a reasoning part (shown as "Thought"), `done` to `finish`, `error` to `error`, `cancelled` to "(stopped)". A terminal event with `next_run_id` keeps the same message open and streams the next run. The BFF sends `x-owner: demo-user` (in place of an auth layer) and `x-apigw-api-id`. All tabs are that one user, so a fourth chat still answering gets 429 until one finishes (`MaxActiveRuns`, default 3, is per user). When the run goes quiet the service ends the stream with `idle`; the BFF polls the run's status and streams again from the last id, and when the stream function is full it reads `GET /api/runs/{id}/events` instead (`run_events` in `bff.py`).

```bash
scripts/deploy.sh                      # writes service/outputs.json, which bff.py reads
uv run python demo/bff.py              # :8766
cd demo/web && bun install && bun run dev   # http://localhost:5174
```

Ask for something long, refresh mid-answer, and the answer replays and keeps streaming. Steering a live run is not wired into the UI: the input is disabled while a run streams, as in the original app.
