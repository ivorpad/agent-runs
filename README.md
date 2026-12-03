# Implementation guide: resumable OpenAI Agents SDK runs on AWS Lambda

For an agent implementing a production chat agent on AWS. Every rule says where it comes from:

- **verified**: run against real AWS (eu-west-2) or the OpenAI API (`gpt-6-luna`, openai-agents 0.26.2) on 2026-12-02 and 2026-12-03, through `scripts/deploy.sh`, `service/verify.py` (6 of 6 checks: routing, owner checks, cancel, steering, budget continuation, killed worker and DLQ) and `service/load_viewers.py`. Checks that need Lambda internals (warm containers, `os._exit` crashes, the ablation) ran on a single-file build of the same design that started the worker with Lambda async invoke; those items say so. The test stacks are deleted.
- **verified locally**: driven on [ministack](https://github.com/ministackorg/ministack) with the real OpenAI API by the verification skill in `.claude/skills/verify-agent-runs/` (26 journeys, one per state transition; see [Development](#development)).
- **tested offline**: `tests/` (86 tests: moto instead of DynamoDB, `ScriptedModel` instead of OpenAI, in-process instead of Lambda).
- **waf**: a best practice from the [AWS Well-Architected Framework](https://docs.aws.amazon.com/wellarchitected/latest/framework/) or its lenses; see [Citations](#citations).
- **docs**: AWS or OpenAI documentation.
- **(inferred)**: a design decision from this work, not tested.

Authentication and authorization are out of scope here. The contract: your auth layer gives the API function a trusted **owner** id per request, and every call below takes it.

![Architecture: browser to ALB, VPC endpoint, private API Gateway, API function, SQS runs queue, LLM worker function, DynamoDB, Secrets Manager, SQS DLQ and the OpenAI API](docs/architecture.png)

Source: [`docs/architecture.drawio`](docs/architecture.drawio), built from `docs/architecture.json`.

## Contents

| You need to... | Go to |
|---|---|
| Understand the shape of the system | [Architecture](#architecture) |
| Build the worker that runs the agent | [Step 1](#step-1-llm-worker-lambda) |
| Build the API function: start runs, stream, resume | [Step 2](#step-2-api-function) |
| Add a tool that changes something (payment, booking, email) | [Step 3](#step-3-side-effecting-tools) |
| Pause for approval, cancel, or steer a run | [Step 4](#step-4-approvals-cancel-and-steering) |
| Keep long chats inside the context window | [Step 5](#step-5-long-conversations) |
| Put it behind API Gateway and an ALB | [Step 6](#step-6-api-gateway-and-alb) |
| Set up alarms, logs, tracing and recovery | [Step 7](#step-7-operations) |
| Check the design against AWS Well-Architected and the Generative AI Lens | [Well-Architected review](#well-architected-review) |
| Find the reference code | [Files](#files) |
| Deploy, try the demo chat, destroy | [Development](#development) |

## Architecture

```mermaid
flowchart TB
  browser([Browser]) -->|POST run, GET stream SSE,<br/>poll status when idle| alb[ALB]
  subgraph aws [AWS]
    subgraph vpc [VPC]
      alb -->|HTTPS| vpce[execute-api VPC endpoint]
    end
    vpce --> apigw[API Gateway REST<br/>private, STREAM]
    apigw -->|everything else| api[API function<br/>start, status, events, cancel, input]
    apigw -->|GET .../stream| stream[Stream function<br/>SSE while the run generates,<br/>reserved concurrency]
    api -->|SendMessage; 429 only past<br/>the owner's active-run cap| queue[[SQS runs queue]]
    queue -->|event source, max concurrency| worker[LLM worker function<br/>Agents SDK, reserved concurrency]
    worker -->|continue, next hop| queue
    queue -.->|redrive after 5 failed receives| dlq[[SQS DLQ]]
    worker -->|append events, checkpoints, action items| ddb[(DynamoDB<br/>runs, run log, chats; TTL 7 days)]
    api -->|create run, claim chat, read run log| ddb
    stream -->|tail run log| ddb
    api -->|GetSecretValue| sm[Secrets Manager<br/>OpenAI key]
    worker -->|GetSecretValue| sm
    stream -->|GetSecretValue at start| sm
  end
  worker -->|Runner.run_streamed;<br/>close orphan calls| openai([OpenAI API<br/>conversation_id])
  api -->|conversations.create, first message| openai
```

OpenAI keeps the conversation history (`conversation_id`). DynamoDB keeps run state and the run log.

```mermaid
stateDiagram-v2
  [*] --> queued: POST run (hop 0)
  queued --> running: take at the message's hop
  running --> queued: budget or input stop, hop + 1 (at most MAX_HOPS)
  running --> completed: answered, no pending input
  running --> cancelled: cancel
  queued --> cancelled: cancel before any worker takes it
  queued --> failed: not taken in MAX_QUEUE_S (hop 0) or MAX_HOP_WAIT_S
  running --> failed: no heartbeat for STALE_S, error, past MAX_HOPS
  completed --> [*]
  cancelled --> [*]
  failed --> [*]
```

Every arrow is one conditional write (`runs/model.py`, `ALLOWED_FROM`). A run that ends with input it never read hands that input to a new run on the same chat (`next_run_id` on the terminal event).

- **Run log**: every agent event is appended to DynamoDB under (`run_id`, `seq`). The stream function streams by tailing it, so the run never depends on the viewer's connection. A refresh reconnects with `?after=<last seq>`, the last sequence number it saw. Resume from the middle **verified**: `?after=5` returned events 6, 7, 8 and onward.
- **Conversation**: one OpenAI `conversation_id` per chat, stored on the chat item. The app does not store history. **verified**: a second run on the same id remembered the first.
- Why DynamoDB, not SQS, for the run log: receiving and deleting an SQS message removes it from the queue, so a second reader or a reconnect would lose events. A DynamoDB query by `run_id` and `seq` can be repeated by any number of readers. SQS carries only the work: one message per worker invocation.
- **Run states**: `queued → running → (queued → running)* → completed | cancelled | failed`. A run is `queued` while its message waits for a worker, at the start and between continuation hops. Entering `queued` stamps `queued_at`, entering `running` stamps `heartbeat_at`, in the same conditional write. A worker takes a queued run only at the hop its message names (`take`), so a duplicate or late message finds nothing to take.

## Step 1: LLM worker Lambda

The worker reads the runs queue through an SQS event source mapping, runs the agent, and writes every event to the run log. The worker is its own Lambda function (`APP_ROLE=worker`, same code), for two reasons. Its only route, `POST /events`, must not be reachable through API Gateway, or any client could post a job and run a queued run, someone else's included, outside the concurrency cap. And Lambda's SQS docs say: "make sure that your function's reserved concurrency is greater than or equal to the total maximum concurrency for all Amazon SQS event sources on the function. Otherwise, Lambda might throttle your messages." On a shared function that reservation would cap the API too. The worker function gets `ReservedConcurrentExecutions` equal to `MaximumConcurrency`.

1. Create one event loop per container and reuse it: `LOOP = asyncio.new_event_loop()`, then `LOOP.run_until_complete(main(event))` in the handler. **verified**: with `asyncio.run()`, every warm invocation failed with `RuntimeError: Event loop is closed`, because the module-level OpenAI client stays bound to the closed loop. Cold starts passed, so local tests never show this.
2. Create the client with `AsyncOpenAI(max_retries=0)` and `set_default_openai_client(...)`, and put `ModelSettings(retry=CONVERSATION_RETRY)` on the agent (`agent_runs/adapters/agent.py`). That retries only "Another process is currently operating on this conversation" (HTTP 400, nothing processed). **verified**: that error appears when two requests touch one conversation. A timed-out request may already have added a turn, so timeouts are not retried (inferred).
3. Read the OpenAI key from Secrets Manager once per container. Keep it out of the run context. The live scripts in `experiments/openai/` read `OPENAI_API_KEY` from the environment or `.env` instead.
4. Run with `Runner.run_streamed(agent, input, conversation_id=conv_id, context=ctx)` and append each event as its own item. Flush every 250 ms. **verified**: tokens reached the client in bursts 0.25–0.5 s apart; shorter intervals trade smoother output against more DynamoDB requests (inferred).
5. Always end the log with a terminal event (`done`, `error` or `cancelled`) and set the run status. [GENREL03-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel03-bp01.html) (waf): recover from failure gracefully, so the viewer always learns how the run ended. Set status and release the chat **before** appending the terminal event. **verified** race: with the event first, a client that sent its next message on seeing `done` intermittently got 409.
6. **Run budget**: each invocation runs at most `RUN_BUDGET_S` (below the Lambda timeout). On each control check (every 1 s while events flow), past the budget: `result.cancel(mode="after_turn")`, `save_checkpoint`, put the run back in `queued`, append `continued`, send a `kind=continue` message to the runs queue, up to `MAX_HOPS`. **verified** with a 20 s budget and a 90 s tool call: the run continued in a second invocation and answered. The Lambda function timeout maximum is "1,800 seconds (30 minutes)" (docs, Lambda quotas); API Gateway streaming still caps each stream at 15 minutes. [GENREL03-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel03-bp02.html) (waf) wants timeouts on agentic workflows, "freeing resources that might have been consumed by unexpected long-running execution loops". If the turn already finished with an answer (`result.final_output` set), end the run instead of resuming: resuming a finished turn makes the model write the whole answer again (**verified**).
7. **Heartbeat**: a separate task writes `heartbeat_at` on the run meta item every 10 s. The stream reader checks every 5 s; when the run is `running` and the heartbeat is older than `STALE_S`, it marks the run `failed` (conditional on the heartbeat it read, so one reader wins) and appends `error: worker lost`. **verified**: a worker killed with `os._exit` 5 s in produced that error after 29.5–34.5 s with `STALE_S=30`. Without it, a killed worker leaves the run `running` and the viewer gets pings forever. A failed heartbeat write is logged and retried on the next beat, because `STALE_S` spans several beats; letting one throttled write end the heartbeat would get a live worker reported lost and let a second run start on the chat while the first still writes (tested offline). The heartbeat write is conditional on `running`: once the run was ended elsewhere, the worker stops the agent at once, and the run log refuses any event after the terminal one (`LogClosed`).
8. **Queue the work in SQS, not with Lambda async invoke.** The API function sends `kind=start` with `SendMessage`; an event source mapping with `BatchSize: 1` and `ScalingConfig.MaximumConcurrency` delivers it to `POST /events`. Size `MaximumConcurrency` from your OpenAI rate limit: the runs that can stream tokens at once without 429s. [GENREL01-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel01-bp01.html) (waf): "implement request buffering using a message queue service, which can help smooth out irregular traffic patterns and avoid overwhelming the model endpoints". **verified** (`experiments/queue-vs-async/`, one run of 20 fake 30 s runs, at most 2 workers, ideal 300 s): SQS with `MaximumConcurrency: 2` finished all 20 at 382 s, longest wait 347 s; async invoke with reserved concurrency 2 finished at 1176 s, longest wait 1143 s, with workers idle between retries. Lambda backs off throttled async events "from 1 second after the first attempt to a maximum of 5 minutes" (docs), and `MaximumRetryAttempts: 0` does not stop those retries (all 20 async runs started eventually).
9. **Never rerun an agent from the queue.** The guarantee comes from the run, not the queue: every message carries the hop it is for, and `take` is a conditional write on `status = queued AND hops = <hop>`. A duplicate, a late copy of an earlier hop's message, or a redelivery after a crash finds nothing to take and returns. Checking the status alone is not enough: a run is `queued` again between hops, so a late duplicate of the start message would take it, re-ask the original question and lose the steering input (tested offline, `test_f1_*`). The redrive policy is `maxReceiveCount: 5` with a visibility timeout of six times the function timeout. SQS docs: "we don't recommend setting the number of maximum receives to 1 for a dead-letter queue", because SQS can mark a message delivered "although the consumer has never received it"; with 1, such a run would go to the DLQ without ever running. Lambda's docs recommend at least 5. [Serverless Lens, Failure management](https://docs.aws.amazon.com/wellarchitected/latest/serverless-applications-lens/failure-management.html) (waf): "Use a dead-letter queue mechanism to retain, investigate, and retry failed transactions." Only a message that crashes every worker (a poison message) reaches the DLQ. Tested offline; `service/verify.py` checks it on AWS.
10. **Admit per owner; let SQS hold the rest.** There is no global shed. `POST /api/chats/{chat_id}/runs` returns 429 with `Retry-After: 5` only when that owner already has `MAX_ACTIVE_RUNS` (3) runs queued or running; any other run waits in the queue for a worker, however deep it gets. The count comes from a sparse index: a run item carries `active_owner` from creation until the write that ends it removes it, so the KEYS_ONLY index `active` lists exactly an owner's live runs. Only at the cap are those runs read one by one, and one that stalled is reaped there, so a dead worker never holds a slot. The index is eventually consistent, so concurrent starts by one owner can briefly pass the cap. AI Systems Engineering (ch. 4) puts admission and fairness first and shedding last; [GENOPS02-BP03](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops02-bp03.html) (waf, risk High), "rate limit and throttle managed inference", is met by `MaximumConcurrency` on the worker, not by refusing users. A global 429 would tell every user the service is full because some other users are busy (inferred).
11. **Judge each wait by its own limit** (`Run.stalled`). A new run still queued after `MAX_QUEUE_S` (600 s) fails with `not started`; a continuation gets `MAX_HOP_WAIT_S` (300 s), because its viewer already has part of the answer and continuations share the queue with new runs (no priority in SQS); a running worker that stops beating for `STALE_S` fails with `worker lost`. The chat lease covers all of it: `RUN_BUDGET_S × (MAX_HOPS + 1) + MAX_QUEUE_S + MAX_HOPS × MAX_HOP_WAIT_S`. One limit for every wait does not work: with only `STALE_S`, a run whose worker is merely throttled is reported `worker lost` after 45 s, and the worker that starts later hits `failed -> running` (tested offline, fake clock). The reader is not the only place that judges: a new message on a chat held by a stalled run, and input to a stalled run, reap it first. Otherwise, with nobody streaming, a dead worker would keep the chat locked for the whole lease (3000 s with the defaults).
12. **Every way a run ends goes through `Lifecycle.finish`.** It ends the run and removes its pending input in one conditional write, hands that input to a new run on the same chat (the terminal event carries `next_run_id`, and the chat passes straight to the new run), frees the chat, then writes the terminal event, which closes the log. So input accepted with 202 is never dropped: not when the run fails, not when it hits `MAX_HOPS` (an answered run then ends `done`, an unanswered one `error`), not when the worker died, and not when a continuation's worker fails before the agent starts (that hop's input lives only in the queue message, so `finish` carries it). The worker function sets `AWS_LWA_ERROR_STATUS_CODES: "500-599"`: the Web Adapter otherwise reports every HTTP status as a successful invocation ("This feature is disabled by default", adapter README), and SQS deletes the message of a successful one, so an error before `take` would never be retried. That a 5xx fails the invocation is tested offline and locally (the local bridge stands in for the adapter), not on AWS: if the adapter reported it as success, the message would be deleted and the run reaped as `not started` after `MAX_QUEUE_S`, with its input handed on, so the cost is a visible failure instead of a retry, never a lost message or a second run. If `SendMessage` fails after a run was created, the run ends `error: could not queue the run` and frees the chat, so the retry gets 202 instead of 409 for the whole lease. Each case is pinned in `tests/test_guarantees.py` or `tests/test_service.py`.

13. **Close tool calls a dead worker left open.** A worker killed between the model's function call and the tool's output (a crash, a Lambda timeout, OOM) leaves the call in the chat's OpenAI conversation with no output, and OpenAI then refuses every later turn with `400 No tool output found for function call`. Before a run starts a turn (a new run or a new turn, not a checkpoint resume), the worker lists the conversation's last 100 items and adds a `function_call_output` saying the tool was interrupted for each call without one (`adapters/conversations.py`). **verified locally**: without it, 4 of 4 crash journeys left the chat unusable; with it, 0 of 7.
14. **Known gap: a worker killed while the model is streaming locks the conversation.** OpenAI keeps answering "Another process is currently operating on this conversation" after the client dies mid response. **verified** against the OpenAI API (`.claude/skills/verify-agent-runs/probes/`, client killed 3 s into the stream): 3 of 5 kills locked the conversation, one for between 258 and 320 s. Retrieving the response does not release it, and `responses.cancel` refuses synchronous responses ("Cannot cancel a synchronous response"). The busy retry (item 2) gives up after 15 s, so runs on that chat fail with that error until the lock clears. Not handled.

Done when: a run ends with exactly one terminal event, on a cold and a warm container; a killed worker produces `error: worker lost`, and the redelivered message runs nothing; a poison message reaches the DLQ after `MaxReceiveCount` receives; an owner's fourth live run gets 429 and another owner's run is accepted; `POST /events` on the API returns 404.

Reference: `application/worker.py` (`Worker.run`, `_drain`, `_LogWriter`, `_heartbeat`), `application/policy.py` (`decide_stop`, `decide_next`), `application/lifecycle.py` (`Lifecycle.finish`, `reap`); `main.py` for 1–3 and 8; `service/template.yaml` for 8–9; `runs/model.py` (`Run.stalled`) for 11; `adapters/conversations.py` for 13. Paths are under `src/agent_runs/`.

Flush and control run on timers beside the agent stream, not on incoming events. Driven by events, the worker would hold `tool_called` back until the tool returned and could not cancel or steer during a long tool call (`test_cancel_stops_the_run`, `test_worker_killed_mid_run_is_reported_lost`).

## Step 2: API function

1. **Start**: `POST /api/chats/{chat_id}/runs` with the message. Create the chat (and its OpenAI conversation) on first use.
   - `create_run(owner, run_id, chat_id)`. Create and resume are separate calls, so an unknown id is `NotFound`, never a silent new run.
   - `claim_chat(owner, chat_id, run_id)` returns the `conversation_id` and gives this run a lease. A second run on the same chat gets `ChatBusy`; return HTTP 409.
   - Send the worker job to the runs queue and return HTTP 202 with `run_id` (429 when the owner is at `MAX_ACTIVE_RUNS`, Step 1). Serverless Applications Lens, [Serverless Event Submission with Status Updates](https://docs.aws.amazon.com/wellarchitected/latest/serverless-applications-lens/aws-step-functions-2.html) (waf): "the best practice is to pursue an asynchronous workflow after the client submits the request".
2. **Stream**: `GET /api/runs/{id}/stream?after=N`, served by its own function (below).
   - `get_run(owner, run_id)` first: another owner gets `Forbidden`. The run id comes from the client, so it proves nothing about who may read the run.
   - Query the event range with `ConsistentRead=True` every 250 ms and emit `id: <seq>` with each event. When events share a partition with other items, bound both ends: `SK BETWEEN evt#<after+1> AND evt#9999999999`. **verified** bug: `SK > evt#<after>` also returned the `meta` and `state` items, which sort after `evt#`.
   - Send `: ping` after 15 s without output. **verified**: 8-byte pings passed a 90 s quiet stretch through Lambda and API Gateway.
   - **Stop when the run goes quiet.** After `IDLE_CLOSE_S` (20 s) without an event, send `data: {"type": "idle", "poll_after_ms": 3000}` (no `id:`, it is not in the log) and end. A stream holds a Lambda instance for its whole life, so without this a queued run or a long tool call would cost one instance per viewer for nothing. The client then polls `GET /api/runs/{id}` (`{run_id, status, last_seq}`, which also reaps a stalled run) every `poll_after_ms` and streams again with `?after=` once `last_seq` passes its last id or the run has ended.
   - Stop at a terminal event. Stop at about 14 minutes (`max_stream_s`, 840 s) so the client reconnects with `?after=`; the stream function's timeout is 900 s so the stream always ends itself first (`tests/test_template.py`). Stop when `request.is_disconnected()`: "streamed responses are not interrupted or stopped when the invoking client connection is broken. Customers are billed for the full function duration" (docs, Lambda response streaming).
3. **Streams run on their own function** (`StreamFn`, `ReservedConcurrentExecutions` `StreamConcurrency`, default 50). API Gateway sends `GET /api/runs/{run_id}/stream` there and every other route to the API function, so open streams can never take the concurrency that starting, steering or cancelling a run needs. A greedy `/{proxy+}` skips any subtree with an explicit sibling ("/{proxy+} refers to any resources under the root resource except for the /parent[/*] resources", API Gateway guide), so making the stream path explicit needs catch-alls at `/api/{rest+}`, `/api/runs/{run_id}` and `/api/runs/{run_id}/{rest+}`; by that rule every other `/api/...` route would get 403 "Missing Authentication Token" without them (not deployed that way to check). A method the explicit resource lacks still falls to its greedy sibling: **verified** `POST /api/runs/{id}/stream` reached the API function's 405. `test_every_client_route_reaches_its_function` resolves each client route by these rules. **verified** on AWS: start, status, events, input, cancel reached the API function and `GET .../stream` the stream function. Past the reservation a viewer is refused with `500 {"message": "Internal server error"}` from API Gateway, not 429 (**verified** with `StreamConcurrency` 1: the first viewer streamed 326 frames, the second got the 500). It reads the same log as JSON, `GET /api/runs/{id}/events?after=N` (`{status, events: [{seq, ...}]}`; **verified**: all 326 events), and tries the stream again. A client cannot tell this 500 from a stream function bug, so it treats every 5xx on a stream as refused; `/events` serves the log either way.
4. Python streaming needs the Lambda Web Adapter (`AWS_LWA_INVOKE_MODE=RESPONSE_STREAM`). Native streaming supports Node.js only (docs). Non-HTTP invokes reach the app at `POST /events`; here that route exists only on the worker function (`APP_ROLE=worker`), not on the API (`AWS_LWA_PASS_THROUGH_PATH`, default `/events`; docs). Do not pad events: two articles report about 100 KB of buffering, but **verified** 60-byte events arrived within 0.01–0.09 s through a Function URL and through API Gateway REST `STREAM`, both with LWA 0.9.1 and with FastAPI.
5. **What a chat client must do.** The server keeps every accepted message, but the client has to follow it:
   - Follow the stream contract: on `idle`, poll status and stream again from the last id; on a refused stream (429 or 5xx), poll `/events`. `demo/bff.py` (`run_events`) and `service/client.py` (`Client.stream`, used by `service/verify.py` and the local journeys) do both.
   - When the terminal event (`done`, `error` or `cancelled`) carries `next_run_id`, open `GET /api/runs/{next_run_id}/stream` at once. That run answers input the ended run accepted but never read (Step 1, item 12). It runs whether or not anyone streams it, so a client that ignores the field pays for an answer the user never sees.
   - `POST /api/runs/{id}/input` returns `{"input": "queued"}` (steers the live run) or `{"run_id": <new>, "input": "new_run"}` (the run had ended: stream the new id).
   - 409 on input means the run is being cancelled. Keep the user's text in the box and enable send again once the stream shows `cancelled`; sending it then starts the next run. 409 on a new run means the chat is busy; 429 means this user already has `MAX_ACTIVE_RUNS` live runs, retry after `Retry-After`.

Done when: two concurrent POSTs on one chat give one 202 and one 409; another owner's stream request is refused; a refresh mid-run with `?after=<last id>` continues without gaps or repeats. A terminal event with `next_run_id` is followed by a stream of that run.

**verified** through ALB → VPC endpoint → private API: another owner got 403 on stream, cancel, input and a new run on the chat; no owner 401; unknown run 404. Concurrent POSTs gave 202 then 409, and after release 202 again (3 of 3 runs). Turn 2 on the chat answered "Ivo" from turn 1 via `conversation_id`.

Reference: `adapters/http.py` (routes; owner from the `x-owner` header standing in for your auth; `NotFound` 404, `Forbidden` 403, `Conflict` and `AlreadyExists` 409, malformed bodies 422, malformed jobs 400), `application/reader.py` (`tail`), `runs/repository.py` (`create`, `get`), `chats/repository.py` (`claim`, `release`).

A viewer reconnecting with `?after=` past the terminal event gets an immediate end of stream instead of polling to the 14-minute cap, and `poll_delay` caps its exponent so it cannot overflow after 1,024 empty reads. `start_run` creates the OpenAI conversation only for a chat's first message, so no run orphans a conversation.

## Step 3: Side-effecting tools

Applies to any tool that changes something outside your system. Read-only tools skip this step. The agent in `adapters/agent.py` has only read-only demo tools (`lookup_order`, `slow_lookup`), so no tool calls the ledger yet and no live check covers it: a new side-effecting tool goes through `once` and gets a journey (`.claude/skills/verify-agent-runs/machines/not-drivable.md`).

1. Inside the tool, wrap the provider call in `store.once(owner, run_id, tool, args, call)`. Pass the key `call` receives to the provider as its idempotency key. [REL04-BP04](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel04-bp04.html) (waf): "Your clients can safely retry after a timeout or missing response without creating duplicate records." The claim is one conditional write, so two workers can't both pass the check. **verified** on Lambda with a real crash (`os._exit`) after the provider call and before the checkpoint, 3 runs per arm: without `once`, 2 refunds every time; with it, exactly 1.
2. When the provider confirms it did nothing (a declined card, for example), raise `SideEffectRejected`. The record is cleared so a later attempt can run.
3. Handle `ActionUncertain` (a previous attempt started and never recorded an outcome) by asking the provider with the idempotency key, then calling `complete_action` or `reset_action`. A blind retry could repeat a charge the provider already made (inferred).

Done when: a crash injected after the provider call and before the checkpoint produces one provider call across the resume.

Reference: `actions/ledger.py` (`ActionLedger.once`, `complete`, `reset`), `experiments/ablation/` (the crash test).

## Step 4: Approvals, cancel and steering

1. **Approval**: give the tool `needs_approval=True`. When `result.interruptions` is non-empty, call `save_checkpoint(owner, run_id, result.to_state(), version)`, set status `paused_approval`, and write an `approval_required` event that ends the stream. On the decision, `load_checkpoint(owner, run_id, agent, context=<fresh trusted context>)`, then `state.approve(item)` or `state.reject(item)`, then `Runner.run(agent, state, conversation_id=...)`. **verified**: pause, save, load in another invocation, approve, resume; the tool ran once and the conversation held no duplicates.
2. **Checkpoint content**: `RunState.to_json()` writes a dict run context verbatim even when you pass `context_serializer` (openai-agents 0.26.2). **verified**: a secret in the context reached DynamoDB until `save_checkpoint` blanked `data["context"]["context"]`. Approval records live beside it and are kept. Pass identity and secrets back with `context_override`. The SDK docs: `from_json`/`from_string` "do not authenticate the snapshot or the person submitting it" (docs).
3. **Cancel**: `POST /api/runs/{id}/cancel` sets `cancel_requested` on the run; the worker reads it on each control check and calls `result.cancel(mode="immediate")`, then ends with `cancelled`. **verified**: 0.53 s from the request to the `cancelled` event, after 85 of about 600 words. `mode="after_turn"` is wrong for a user stop: **verified** it let the whole 607-word answer finish. Keep your own status: `result.is_complete` reported complete right after `cancel(mode="after_turn")`, before the run had answered (**verified**). Cancel also drops input sent before it, and input sent while the run is stopping gets 409; once the run has ended, the same call starts the next run. This matches a chat app's Stop: nothing restarts on its own. A queued run is cancelled on the spot, so no worker ever starts it. The worker keeps checking after an input or budget stop, so a cancel that follows a steer still ends the run at once. (tested offline: `test_f2_*`, `test_adv_cancel_while_queued_*`).
4. **Steer with new input**: `POST /api/runs/{id}/input` appends to `pending_input`; the worker calls `cancel(mode="after_turn")`, then either resumes the checkpoint with `state.add_input(...)` (turn unfinished) or starts a new turn with the input on the same `conversation_id` (turn already answered). Read `pending_input` on every stop, whatever triggered it. **verified**: input sent mid-story produced `continued (why=input)` and the reply "BANANA". A budget stop that races the input must still carry it (`decide_next`).
5. **Answer a question the agent asked**: the agent's question ends the run with `done`. `POST /api/runs/{id}/input` on an ended run starts the next run on the same chat and returns `{"run_id": <new>, "input": "new_run"}`; stream that id. The context comes from the chat's `conversation_id`, so nothing is copied. Steering a live run and answering an ended one use the same call. Input that arrives in the last control interval of a run that finishes on its own becomes a new turn (`decide_next`), and input written between the worker's last read and its `completed` write goes to the next run (Step 1, item 12). Both are tested offline.
6. **Long runs**: the run budget in Step 1 is the continuation mechanism. **verified** across two invocations.
7. **Why not Step Functions or Lambda durable functions for steering and questions**: both pause a workflow until a callback, without compute. This design already pauses that way: a stopped run is a checkpoint in DynamoDB plus a conversation at OpenAI, and the next step is a new queue message. Durable functions invoked by SQS are limited to "the maximum function timeout: 30 minutes" for the whole execution (docs), the same as a plain Lambda; through async invoke they run up to a year but take the async backoff measured in Step 1. Step Functions has no limit across executions, so it would still need the queue to cap OpenAI load. Neither carries the token stream, so the run log stays. Revisit if one run must hold open for longer than 30 minutes of compute, or the flow spans several services (inferred from the docs). AWS's own examples, checked 2026-12-03: the durable-function agent samples (re:Invent 2026 API316, the multi-agent healthcare blog, `sample-ai-workflows-in-aws-lambda-durable-functions`) call the model from inside the durable execution, handle throttling with step retries, cap concurrency only within one execution, and stream no tokens. `aws-samples/sample-ambient-agent` uses this design: SQS in front of a worker with `reserved_concurrent_executions=20`, commented "Cap concurrent model invocations so a burst of signals cannot saturate the Bedrock quota", and a human's answer enqueues a new message for a job in `awaiting_human`.

Done when: an approval round-trip runs the tool once, the stored checkpoint contains no secret, and another owner cannot load it.

## Step 5: Long conversations

1. Set `ModelSettings(context_management=[{"type": "compaction", "compact_threshold": N}])`. **verified** with N=1000: input stayed about 1K tokens across turns and the model still knew facts from the first turn. OpenAI's docs use 200,000 as the example threshold.
2. Also set `truncation="auto"` so an overflow trims instead of failing. **verified** at `gpt-6-luna`'s 922,000-token input limit:

| Request shape | `truncation="auto"` | Default `disabled` |
|---|---|---|
| `conversation_id` | OK; oldest turns dropped (the model forgot the user's name) | HTTP 400 |
| `previous_response_id` | HTTP 400 | not tested |
| input array | HTTP 400 | HTTP 400 |

3. Every turn bills the whole retained history as input: "all previous input tokens for responses in the chain are billed as input tokens in the API" (docs). Compaction is what keeps that flat (inferred from the verified token counts).
4. Conversations are "not subject to the 30 day TTL" (docs). Delete a chat's conversation when the chat is deleted.
5. Grow conversations through responses. **verified**: conversations filled in bulk with `conversations.items.create` (about 1M tokens) answered every request with "Another process is currently operating on this conversation" for over 60 s.

Done when: a chat past the compaction threshold keeps answering, and an early fact survives compaction.

## Step 6: API Gateway and ALB

1. Integration URI: `arn:aws:apigateway:${R}:lambda:path/2021-11-15/functions/<function-arn>/response-streaming-invocations`, with `responseTransferMode=STREAM`. In zsh, write `${R}:lambda`: `$R:lambda` applies the `:l` lowercase modifier and silently breaks the ARN (**verified**). zsh also passes an unquoted multi-word variable as one argument; split it with `${=VAR}` (**verified**).
2. Create the integration with `put-integration --response-transfer-mode STREAM`, or import OpenAPI with `responseTransferMode: "STREAM"` (docs). Streams last "up to 15 minutes"; the idle timeout is "5 minutes" for Regional or private endpoints and "30 seconds" for edge-optimized (docs).
3. Streaming turns off endpoint caching, content encoding and VTL response mapping (docs). Compress nothing.
4. ALB idle timeout: "By default, Elastic Load Balancing sets the idle timeout value for your load balancer to 60 seconds", and "The valid range is 1 through 4000 seconds" (docs, ALB attributes). The docs advise sending "at least 1 byte of data before each idle timeout period elapses"; the 15 s pings do that for any value of 20 s or more (inferred).
5. ALB to a private API: IP target group pointing at the execute-api VPC endpoint IPs (look them up through the endpoint's `NetworkInterfaceIds`), HTTPS on 443, health check success codes `200,403`. The API needs a resource policy allowing `aws:SourceVpce`. The VPC endpoint must be told which private API a request is for, in one of two ways:
   - **`x-apigw-api-id: <api id>` header on every request.** This is what was **verified**: with the ALB idle timeout at its 60 s default, pings arrived at 17.9, 33.0, 48.1, 63.2, 78.4 and 93.4 s across a 90 s quiet tool call, and the run answered. The ALB forwards the header but cannot add it, so the client must send it: a `fetch`-based client (the AI SDK transport takes custom headers) can; a plain `EventSource` cannot. Without it, expect 403.
   - **A private custom domain name mapped to the API**, so the hostname identifies it and browsers need no extra header (docs, AWS re:Post). **Not verified.**

   CloudFormation does not expose the endpoint's IPs, so `scripts/deploy.sh` registers them after each deploy; until then the ALB answers 503 (**verified**). Ask whoever runs your ALB which of the two it uses before relying on this step. The test ALB used an HTTP listener limited to one IP; production terminates TLS on the ALB.
6. After a new deployment, `{"message":"Missing Authentication Token"}` for a few seconds means the route is not live yet (**verified**).
7. Rate limits: [REL05-BP02](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp02.html) (waf), throttle requests. Stage throttling rejects excess with HTTP 429; usage plans add per-client limits (docs).

Done when: `service/stream_test.sh` through your ALB shows pings every 15 s across a 90 s quiet tool call and ends with `exit=0`. The whole topology is in `service/template.yaml`.

## Step 7: Operations

[REL06-BP03](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel06-bp03.html) (waf): "Your alarms are based on service and application metrics that reflect workload health. When an alarm threshold is breached, the appropriate personnel and systems are notified promptly."

The [Serverless Applications Lens, Metrics and alerts](https://docs.aws.amazon.com/wellarchitected/latest/serverless-applications-lens/opex-metrics-and-alerts.html) (waf) says "CloudWatch Alarms should be configured at both individual and aggregated levels" and lists the metrics, as printed for the services this design uses:

| Service | Alarm on |
|---|---|
| Lambda | `Duration`, `Errors`, `Throttles`, `ConcurrentExecutions` |
| API Gateway | `IntegrationLatency`, `Latency`, `5XXError` |
| Application Load Balancer | `HTTPCode_ELB_5XX_Count`, `RejectedConnectionCount`, `HTTPCode_Target_5XX_Count`, `UnHealthyHostCount`, `LambdaInternalError`, `LambdaUserError` |
| SQS (runs queue and worker DLQ) | `ApproximateAgeOfOldestMessage`; on the DLQ also `ApproximateNumberOfMessagesVisible` |

1. Model metrics: [GENOPS02-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops02-bp02.html) (waf) asks for "real-time visibility into the performance of your foundation models". Track tokens, latency and the share of runs ending in `error`, from a log metric filter on the worker's terminal event (inferred).
2. Tracing: [GENOPS03-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops03-bp02.html) (waf) and [REL06-BP07](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel06-bp07.html) (waf): "You trace requests across every component, from client to compute to storage." Leave the Agents SDK's tracing on in production; the scripts here turn it off only for tests.
3. Logs: one structured line per run event (run started, terminal status, action claimed or uncertain), carrying `run_id` and owner. Keep message text and tool arguments out of logs (inferred).
4. Least privilege: [GENSEC05-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec05-bp01.html) (waf) aims to "limit and constrain agents from assuming excessive autonomy". `service/template.yaml` scopes one custom role to the table, the secret, the queues and the log groups, and all three functions share it. Give each function its own role: the API function also needs the secret, because it creates the chat's OpenAI conversation.
5. **Size the stream function for viewers watching a run that is generating, not for open tabs.** A stream holds one stream-function instance while events flow and ends after `IDLE_CLOSE_S` (20 s) of quiet; a queued run, a long tool call or a paused run costs a viewer only a status poll every 3 s on the API function. `StreamConcurrency` (50) reserves instances for streams out of the account pool (Lambda docs: "By default, Lambda provides your account with a total concurrency limit of 1,000 concurrent executions across all Event Functions in an AWS Region"), so streams can't throttle the API function, and the API function can't throttle streams. A viewer past the reservation polls `/events` and loses nothing but smoothness. The stage throttle (`ApiRateLimit` 1,000 rps) must cover the polls: about `idle viewers / 3` requests per second (`test_stage_throttle_covers_idle_viewers_polling`). **verified** (`service/load_viewers.py 15 2 60`, 2026-12-03, run budget 20 s): 15 owners each started a run with a 60 s quiet tool call (all 202, no 429; 10 worker slots, so 5 waited in the queue), 2 viewers each. The 30 viewers watched for 3,523 s in total; stream instances were held for 1,371 s of it (CloudWatch `Duration` sum, 84 invocations, 0 throttles), 39%; a stream that stayed open would have held one for all 3,523 s. Peak concurrency did not drop: 30, one per viewer, while every run generated at once. 54 streams ended `idle`, 650 status polls. One run failed with `openai.APIError` mid-stream, and both its viewers got the `error` event. The cost: a viewer who reattaches after `idle` sees new events up to 3 s late, as one burst (the `verify.py` cancel check saw its first text 22 s after start, when 240 words arrived together).

Done when: each alarm above exists, has an alert destination, and fires in a staging test.

## Well-Architected review

Checked on 2026-12-02 and again on 2026-12-03 (all 261 framework practices plus the 51 Generative AI Lens practices, each read in full) against the [AWS Well-Architected Framework](https://docs.aws.amazon.com/wellarchitected/latest/framework/) and its [Generative AI Lens](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/). Only practices that bear on this design are listed. The 2026-12-03 pass found no Critical risk and two High ones: no alarms anywhere (REL06-BP03) and no backups of the table (REL09-BP01). Risk is the level each page states for not following the practice. Status: **met** (verified here), **partial**, or **gap**.

| Practice | Risk | Status | This design |
|---|---|---|---|
| [GENSUS01-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensus01-bp01.html) serverless and auto scaling | Medium | met | Lambda, on-demand DynamoDB, nothing idle |
| [REL05-BP06](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp06.html) stateless components | n/a | met | all run and chat state in DynamoDB; any instance serves any request |
| [REL04-BP02](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel04-bp02.html) loosely coupled dependencies | n/a | met | SQS runs queue plus run log; the viewer never holds the agent |
| [REL04-BP04](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel04-bp04.html) idempotent mutating operations | n/a | met | `once` (ablation: 1 refund instead of 2), conditional creates, chat lease |
| [GENOPS04-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops04-bp01.html) IaC for the lifecycle | High | partial | `service/template.yaml` and `scripts/deploy.sh`; CI tests but does not deploy |
| [GENREL03-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel03-bp02.html) timeouts on agentic workflows | High | partial | run budget, `MAX_HOPS`, heartbeat (verified); tools have no `timeout=` yet |
| [GENCOST05-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gencost05-bp01.html) stopping conditions | High | partial | `max_turns` (SDK default 10), budget, `MAX_HOPS`; no token cap per run |
| [GENREL03-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel03-bp01.html) recover gracefully | Medium | met | terminal `error` event and dead-worker detection (verified); redelivery and DLQ (tested offline) |
| [REL05-BP02](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp02.html) throttle requests | n/a | partial | stage throttling `ApiRateLimit` 1,000 rps / 2,000 burst and the per-owner active-run cap; no per-client request limits (usage plans or your auth layer) |
| [REL05-BP03](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp03.html) control and limit retries | n/a | **gap** | the page wants "exponential backoff with jitter and a maximum attempt or elapsed-time limit"; `CONVERSATION_RETRY` uses a fixed 3 s delay without jitter (max 5 attempts is there) |
| [REL05-BP05](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp05.html) set client timeouts | n/a | **gap** | the OpenAI client keeps its default read timeout of 600 s; the page warns that framework defaults "are often infinite or far higher than your service needs" |
| [GENCOST03-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gencost03-bp02.html) control response length | Medium | **gap** | no `max_tokens` in `ModelSettings` |
| [REL06-BP03](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel06-bp03.html) notifications and alarming | High | **gap** | no CloudWatch alarm or SNS topic in the template, so a filling DLQ or failing OpenAI calls reach nobody (Step 7 lists the alarms) |
| [REL06-BP07](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel06-bp07.html) end-to-end tracing | Medium | **gap** | no X-Ray on the functions or the stage |
| [REL09-BP01](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel09-bp01.html) back up data | High | **gap** | the table has no point-in-time recovery and no deletion protection; it holds the action ledger that stops side effects repeating |
| [GENOPS02-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops02-bp01.html), [GENOPS02-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops02-bp02.html) monitor all layers and model metrics | High | **gap** | no alarms or dashboards (Step 7 describes them) |
| [GENOPS03-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops03-bp02.html) tracing for agents | High | partial | the SDK's tracing stays on in `service/`; not wired to CloudWatch or X-Ray |
| [GENSEC02-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec02-bp01.html) guardrails on responses | High | **gap** | no output guardrails (the SDK has input and output guardrails) |
| [GENSEC04-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec04-bp02.html) sanitize and validate user input | High | **gap** | `q` and steering input are capped at 20,000 characters, with no injection screening or input guardrail |
| [GENSEC05-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec05-bp01.html) least privilege for agents | High | partial | approval for mutating tools, `once`; tools run with the Lambda role's permissions |
| [GENSEC01-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec01-bp02.html) private network to the model | High | gap by choice | OpenAI is reached over the public internet; a private path needs a provider that offers one (for example Bedrock with PrivateLink) |
| [GENSEC01-BP04](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec01-bp04.html) monitor model access | High | **gap** | no OpenAI usage auditing |
| [GENREL05-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel05-bp01.html) multi-Region inference | Medium | gap by choice | single Region, single provider |

**Polling (Step 2): Well-Architected prefers events, and the stream reader is the pattern it warns about.**
- Framework, "Optimize resource provisioning" (SUS02), anti-pattern: "Components poll a queue, table, or partner endpoint on a fixed schedule regardless of whether work has arrived, so the workload consumes resources at a constant rate while doing nothing most of the time." The reader polls DynamoDB every `POLL_S` while a viewer is connected, including through quiet tool calls.
- SUS02-BP01: "You trigger work from events instead of discovering it by polling." COST05-BP05: "For workloads with uneven or bursty demand, moving from polling to events cuts the cost of idle polling."
- Serverless Applications Lens, Reliability "Foundations": frontends "subscribe for real-time changes, or in legacy systems use an additional API to poll its status."
- Generative AI Lens, knowledge-worker co-pilot scenario: "AWS AppSync enables real-time response streaming and conversation threading through GraphQL subscriptions."

**Is there a recommended architecture for this stack?** No. Checked on 2026-12-02 against the Well-Architected Framework and its Generative AI and Serverless Applications Lenses, plus AWS's own reference implementations. No source sets out a resumable LLM stream using only API Gateway REST, Lambda and DynamoDB:
- AWS's async patterns all deliver updates through AppSync, WebSocket APIs, Step Functions or SQS.
- AWS's REST-streaming samples on these components don't resume.
- The only AWS resume pattern (`aws-samples/websocket-sessions-management`, a DynamoDB cursor) runs on WebSocket and replays fixed content.
- The Generative AI Application Builder drops the work when the socket closes.

The design follows the principle the Serverless Lens does state: "the best practice is to pursue an asynchronous workflow after the client submits the request". The stream is a view over the run log in DynamoDB, which stays the record for reconnects and recovery.

Two consequences:
- **Keep the chain asynchronous.** The Serverless Lens Reliability "Foundations" page favours state machines over "multiple synchronous dependency call chains", which rules out piping the worker's stream through the API function.
- **Polling under constraints comes with best practices, not requirements.** The Serverless Lens: "If polling is the only option due to environment constraints, it's a best practice to establish SLAs with the clients to limit the number of empty polls", and, in its delayed-result example, poll "with exponential backoff if the data is not available". It is written for clients polling for async status; applying it to the API function's internal table reader is an inference. It gives no interval or backoff multiplier.

Finding, worded to what the sources support: a reader that polls at a fixed 250 ms through quiet tool calls matches the SUS02 fixed-schedule anti-pattern. A 90 s quiet tool call would cost about 360 empty queries per viewer, and "Queries that do not return results consume the minimum number of read capacity units for that type of read operation" (DynamoDB Query API). Adaptive polling is the documented remedy and is `run_log/polling.py` (`poll_delay`), used by `application/reader.py`: `POLL_S` (0.25 s) while events flow, doubling per empty read to `POLL_MAX_S` (2 s), ±20% jitter, reset on the next event. Unit-tested: a 90 s quiet stretch costs 47 reads instead of 360. Cost: the first token after a quiet stretch can arrive up to `POLL_MAX_S` late. The idle close (Step 2) bounds it further: after 20 s without events the stream ends and the viewer polls status instead.

Counterexample: AWS itself polls at the same rate in a managed service. "The AWS Lambda service polls the stream for new records four times per second" (DynamoDB Streams and Lambda). So 250 ms alone does not show a defect; the concern is application code reading a table on a fixed schedule. A backoff must never treat a quiet stretch as completion: only a terminal event, a stale heartbeat or the cap ends the stream.

What the current design limits: polling runs only while someone is watching a run that is generating, and it stops at the terminal event, after 20 s without events (`idle`), on disconnect and at the 14-minute cap. No documented guidance sets an interval; `FLUSH_S`, `POLL_S` and `CONTROL_S` are environment settings (verified at 250 ms / 250 ms / 1 s). The documented event-driven alternative is DynamoDB Streams (or the worker directly) feeding AppSync subscriptions or an API Gateway WebSocket. That replaces the SSE endpoint and was not built or tested here.

### Citations

Every Well-Architected practice and page cited in this guide, with its official title (checked 2026-12-02 and 2026-12-03; all links resolve).

| ID | Title | Source |
|---|---|---|
| [GENOPS02-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops02-bp01.html) | Monitor all application layers | Generative AI Lens |
| [GENOPS02-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops02-bp02.html) | Monitor foundation model metrics | Generative AI Lens |
| [GENOPS02-BP03](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops02-bp03.html) | Implement solutions to mitigate the risk of system overload | Generative AI Lens |
| [GENREL01-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel01-bp01.html) | Scale and balance foundation model throughput as a function of utilization | Generative AI Lens |
| [GENOPS03-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops03-bp02.html) | Enable tracing for agents and RAG workflows | Generative AI Lens |
| [GENOPS04-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genops04-bp01.html) | Automate generative AI application lifecycle with infrastructure as code (IaC) | Generative AI Lens |
| [GENSEC01-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec01-bp02.html) | Implement private network communication between foundation models and applications | Generative AI Lens |
| [GENSEC01-BP04](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec01-bp04.html) | Implement access monitoring to generative AI services and foundation models | Generative AI Lens |
| [GENSEC02-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec02-bp01.html) | Implement guardrails to mitigate harmful or incorrect model responses | Generative AI Lens |
| [GENSEC04-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec04-bp02.html) | Sanitize and validate user inputs to foundation models | Generative AI Lens |
| [GENSEC05-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensec05-bp01.html) | Implement least privilege access and permissions boundaries for agentic workflows | Generative AI Lens |
| [GENREL03-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel03-bp01.html) | Use logic to manage prompt flows and gracefully recover from failure | Generative AI Lens |
| [GENREL03-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel03-bp02.html) | Implement timeout mechanisms on agentic workflows | Generative AI Lens |
| [GENREL05-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/genrel05-bp01.html) | Load-balance inference requests across all regions of availability | Generative AI Lens |
| [GENCOST03-BP02](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gencost03-bp02.html) | Control model response length | Generative AI Lens |
| [GENCOST05-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gencost05-bp01.html) | Create stopping conditions to control long-running workflows | Generative AI Lens |
| [GENSUS01-BP01](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/gensus01-bp01.html) | Implement auto scaling and serverless architectures to optimize resource utilization | Generative AI Lens |
| [REL04-BP02](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel04-bp02.html) | Implement loosely coupled dependencies | Framework |
| [REL04-BP04](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel04-bp04.html) | Make mutating operations idempotent | Framework |
| [REL05-BP02](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp02.html) | Throttle requests | Framework |
| [REL05-BP03](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp03.html) | Control and limit retry calls | Framework |
| [REL05-BP05](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp05.html) | Set client timeouts | Framework |
| [REL05-BP06](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel05-bp06.html) | Make systems stateless where possible | Framework |
| [REL06-BP03](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel06-bp03.html) | Send notifications with real-time processing and alarming | Framework |
| [REL06-BP07](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel06-bp07.html) | Monitor end-to-end tracing of requests through your system | Framework |
| [REL09-BP01](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel09-bp01.html) | Identify and back up all data that needs to be backed up, or reproduce the data from sources | Framework |
| [COST05-BP05](https://docs.aws.amazon.com/wellarchitected/latest/framework/cost05-bp05.html) | Select components for business-value-driven cost optimization | Framework |
| [SUS02](https://docs.aws.amazon.com/wellarchitected/latest/framework/sus02.html) | Optimize resource provisioning | Framework |
| [SUS02-BP01](https://docs.aws.amazon.com/wellarchitected/latest/framework/sus02-bp01.html) | Implement elasticity for variable workloads | Framework |
| [Serverless Event Submission with Status Updates](https://docs.aws.amazon.com/wellarchitected/latest/serverless-applications-lens/aws-step-functions-2.html) | AWS Step Functions | Serverless Applications Lens |
| [Reliability Foundations](https://docs.aws.amazon.com/wellarchitected/latest/serverless-applications-lens/rel-foundations.html) | Foundations | Serverless Applications Lens |
| [Metrics and alerts](https://docs.aws.amazon.com/wellarchitected/latest/serverless-applications-lens/opex-metrics-and-alerts.html) | Metrics and alerts | Serverless Applications Lens |
| [Failure management](https://docs.aws.amazon.com/wellarchitected/latest/serverless-applications-lens/failure-management.html) | Failure management | Serverless Applications Lens |
| [Scenario: knowledge-worker co-pilot](https://docs.aws.amazon.com/wellarchitected/latest/generative-ai-lens/smbdb-knowledge-worker-co-pilot.html) | SMB/DB knowledge worker co-pilot | Generative AI Lens |

## Files

The package is split by bounded context. Each context owns its model and its DynamoDB repository and depends only on `shared` and `infra`. `application` composes contexts, and `adapters` and `main.py` sit at the edge. `tests/test_architecture.py` fails the build if an import crosses these rules.

| Path (under `src/agent_runs/`) | What |
|---|---|
| `shared/` | `ids.py` (`OwnerId`, `ChatId`, `RunId`, `ConversationId`), `errors.py` (`NotFound`, `Forbidden`, `AlreadyExists`, `Conflict`, `Overloaded`) |
| `infra/dynamo.py` | Table call off the event loop, conditional-failure check, the owner guard |
| `runs/` | `model.py`: `Run`, the `RunStatus` machine (`ALLOWED_FROM`), `StopReason`, `Run.stalled`. `repository.py`: create, get, take (queued at the named hop, stamps `heartbeat_at`), end (returns the unread input), cancel (drops pending input), queue input (live, not cancelling), heartbeat (false once ended), record hop (back to `queued`), claim stalled. `checkpoints.py`: versioned `RunState` checkpoints with the context stripped |
| `chats/` | `model.py`: `Chat`, `ChatBusy`. `repository.py`: create, get, lease (claim, release) |
| `run_log/` | `events.py`: the `Event` union and its wire format (the public SSE contract). `repository.py`: append and read, with its own sequence counter item. `polling.py`: reader backoff |
| `actions/ledger.py` | `ActionLedger`: once-only side effects, `ActionUncertain`, `SideEffectRejected` |
| `application/` | `policy.py` (`decide_stop`, `decide_next`, pure), `lifecycle.py` (`Lifecycle`: start, finish, cancel, reap), `worker_job.py` (the queue message), `worker.py`, `reader.py`, `stores.py` (the repositories over one table) |
| `adapters/` | `agent.py` (Agents SDK: agent, tools, retry policy, event mapping), `conversations.py` (closes tool calls a dead worker left open), `http.py` (FastAPI: `create_app` for the API function, `create_worker_app` for the worker function) |
| `config.py` | `Settings` from the environment, validated on construction |
| `main.py` | Composition root for Lambda: env, boto3, Secrets Manager, OpenAI client, SQS `enqueue`, `APP_ROLE`, test hooks (`test_poison`, `test_crash_after_s`, only with `TEST_HOOKS=1`) |

| Other paths | What | Status |
|---|---|---|
| `tests/` | 86 tests: one file per context, `test_application.py`, `test_architecture.py` (import rules), `test_service.py` (offline pin: HTTP + worker + ScriptedModel), `test_guarantees.py` (duplicates, crashes, cancel, hop limit), `test_conversations.py` (tool calls left open), `test_template.py` (deploy settings) | passing |
| `scripts/build_lambda.sh` | Builds the Lambda zip (arm64, Python 3.13) | run |
| `scripts/deploy.sh` | Deploys or updates the stack: build, upload, secret, `cloudformation deploy`, code push, ALB target registration; safe to rerun | run on 2026-12-03 |
| `scripts/destroy.sh` | Deletes the stack plus the two things it does not own (the secret, with no recovery window, and the code bucket) and checks all three are gone | run on 2026-12-03 |
| `demo/` | Chat UI for a deployed stack: the Vite + AI SDK `useChat` app and a local BFF that maps run events to the AI SDK stream format; see `demo/README.md` | run on AWS 2026-12-03 |
| `service/template.yaml` | CloudFormation: VPC, ALB, execute-api VPC endpoint, private REST API (`STREAM`, throttling `ApiRateLimit` 1,000 rps / 2,000 burst, explicit stream route plus catch-alls), the API function, the stream function (reserved concurrency `StreamConcurrency`) and the worker function (reserved concurrency `WorkerConcurrency`), SQS runs queue with event source mapping (`MaximumConcurrency` `WorkerConcurrency`) and redrive DLQ (`MaxReceiveCount` 5), DynamoDB with TTL and the sparse `active` index, one custom IAM role shared by all three functions. Alarms are not in it | deployed with `scripts/deploy.sh` on 2026-12-03 |
| `service/client.py` | The client contract (stream, idle, poll, re-stream, refused → `/events`) for `verify.py` and the local journeys; `AGENT_RUNS_BASE` targets a local instance, otherwise `service/outputs.json` | used by both |
| `service/verify.py` | Live checks through the ALB, each as its own owner; `python service/verify.py [test names]` | 6 of 6 passing (2026-12-03) |
| `.claude/skills/verify-agent-runs/` | Local verification on ministack with the real OpenAI API: `scripts/up.py`, `doctor.py`, `journeys.py` (26 journeys), `down.py`; `machines/` maps every state transition to its journey; `probes/` reproduces the conversation lock | every journey passes on its own; `chat.reap_dead_holder` fails when its crash lands mid stream (Step 1, item 14) |
| `service/load_viewers.py` | Many owners, many viewers per run, through the ALB; prints how long streams held an instance against how long viewers watched; `python service/load_viewers.py [owners] [viewers] [tool_s]` | run on AWS 2026-12-03 (Step 7) |
| `service/stream_test.sh` | curl that starts a run and prints each SSE line with its arrival time; set `API_HOST`, `API_ID`, `OWNER` | for your network |
| `experiments/queue-vs-async/` | Throttled async invoke vs SQS event source mapping, same fake 30 s run: `template.yaml`, `run.py`, `result.txt` | verified (one run, stack deleted) |
| `experiments/ablation/` | Crash ablation for once-only actions on real Lambda | verified on the async-invoke build |
| `experiments/openai/` | Live OpenAI checks: conversation_id, previous_response_id, compaction, truncation, overflow; need `OPENAI_API_KEY` | verified |

## Development

Requires [uv](https://docs.astral.sh/uv/) and Python 3.13 (the Lambda runtime).

```bash
uv sync                          # creates .venv from uv.lock, dev tools included
uv run ruff check src tests
uv run ruff format --check src tests
uv run mypy                      # strict
uv run pytest                    # offline: moto + ScriptedModel, no AWS or OpenAI calls
scripts/build_lambda.sh          # build/fn.zip for the Lambda (arm64)
OPENAI_KEY_CMD='vault get OPENAI_API_KEY' scripts/deploy.sh   # test stack in eu-west-2
scripts/destroy.sh               # stack, secret and code bucket
```

Verify locally, without AWS (needs OrbStack or Docker; about 11 minutes for all journeys):

```bash
S=$(OPENAI_KEY_CMD='vault get OPENAI_API_KEY' uv run python .claude/skills/verify-agent-runs/scripts/up.py)
uv run python .claude/skills/verify-agent-runs/scripts/doctor.py $S
uv run python .claude/skills/verify-agent-runs/scripts/journeys.py $S   # or name journeys
uv run python .claude/skills/verify-agent-runs/scripts/down.py $S       # evidence stays in .verify/evidence/
```

```mermaid
flowchart LR
  j([journeys.py]) -->|HTTP as a client| api[uvicorn APP_ROLE=api<br/>API and stream routes]
  subgraph ms [ministack container]
    ddb[(DynamoDB<br/>table from template.yaml)]
    q[[SQS runs queue + DLQ]]
    bridge[bridge Lambda<br/>plays the Web Adapter]
    sm[Secrets Manager<br/>OpenAI key]
  end
  api --> ddb
  api -->|SendMessage| q
  q -->|event source mapping| bridge
  bridge -->|POST /events| worker[uvicorn APP_ROLE=worker<br/>under a restart supervisor]
  worker --> ddb
  worker --> openai([OpenAI API])
  j -.->|toggle the mapping, raw messages,<br/>read items for proof| ms
```

The stand-in differs from AWS where `.claude/skills/verify-agent-runs/SKILL.md` says (one process serves the API and stream routes, a restart instead of a fresh Lambda container, ministack's poller timing). API Gateway, the ALB and the VPC endpoint are not emulated: `service/verify.py` covers them on a deployed stack.

The demo chat UI (`demo/`) runs against a deployed stack:

```bash
uv run python demo/bff.py                  # :8766
cd demo/web && bun install && bun run dev  # http://localhost:5174
```

`deploy.sh` covers two steps the template cannot. It registers the execute-api VPC endpoint's IPs in the ALB target group, because CloudFormation does not expose them; without it the ALB answers 503. It strips whitespace from the OpenAI key before storing it: a trailing newline (which `vault get` prints) makes every OpenAI call fail with `APIConnectionError: Connection error.`

CI (`.github/workflows/ci.yml`) runs the same four checks on every push and pull request. Secrets stay out of the repository: `.env` is ignored, the Lambda reads the OpenAI key from Secrets Manager, and the live scripts read `OPENAI_API_KEY` from the environment.
