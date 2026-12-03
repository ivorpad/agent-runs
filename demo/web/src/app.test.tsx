import { render, screen, waitFor } from "@testing-library/react"
import { createAgent } from "@ui-sdk/react/agent"
import { afterEach, expect, test, vi } from "vitest"
import { App } from "./app"

const uiStream = (chunks: object[]) =>
  new Response(chunks.map((chunk) => `data: ${JSON.stringify(chunk)}\n\n`).join("") + "data: [DONE]\n\n", {
    headers: { "content-type": "text/event-stream", "x-vercel-ai-ui-message-stream": "v1" },
  })

const reply = (runId: string, text: string) => [
  { type: "start", messageId: runId },
  { type: "reasoning-start", id: "rs_1" },
  { type: "reasoning-delta", id: "rs_1", delta: "Planning the answer." },
  { type: "reasoning-end", id: "rs_1" },
  { type: "text-start", id: "msg_1" },
  { type: "text-delta", id: "msg_1", delta: text.slice(0, 3) },
  { type: "text-delta", id: "msg_1", delta: text.slice(3) },
  { type: "text-end", id: "msg_1" },
  { type: "finish" },
]

afterEach(() => vi.unstubAllGlobals())

let approve = false
const agent = createAgent({ allow: (step) => !step.confirm || approve })

test("an agent can find every control, and Send needs a person", async () => {
  localStorage.setItem("resumable-chat-id", "chat-1")
  const posts: unknown[] = []
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      if (url === "/api/chats")
        return Response.json({ chats: [{ id: "chat-0", title: "Earlier story", updated_ms: Date.now() - 120_000, active: false }] })
      if (url === "/api/chats/chat-1") return Response.json({ id: "chat-1", title: null, messages: [], active: false })
      if (url === "/api/chat/chat-1/stream") return new Response(null, { status: 204 })
      if (url === "/api/chat") {
        posts.push(JSON.parse(String(init?.body)))
        return uiStream(reply("run-1", "Once upon a time"))
      }
      throw new Error(`unexpected fetch ${url}`)
    }),
  )
  render(<App />)
  await screen.findByRole("textbox", { name: "Message" })

  const components = agent.snapshot().filter((entry) => !entry.offPage && entry.component !== "more")
  for (const entry of components) {
    expect(entry.label, `${entry.component} ${entry.ref} has no name`).toBeTruthy()
  }
  const labels = components.map((entry) => entry.label)
  for (const label of ["Message", "Send", "New session", "Conversation", "Open session: Earlier story"]) {
    expect(labels, `${label} is missing from the snapshot`).toContain(label)
  }
  expect(screen.getByRole("button", { name: "Send" }).getAttribute("type")).toBe("submit")

  const typed = await agent.act({ steps: [{ ref: "Message", action: "setValue", args: ["Tell me a story"] }] })
  expect(typed.ok, typed.error?.message).toBe(true)

  const send = { steps: [{ ref: "Send", action: "press" }] }
  expect((await agent.act(send)).ok).toBe(false)
  expect(posts).toHaveLength(0)
  approve = true
  const sent = await agent.act(send)
  expect(sent.ok, sent.error?.message).toBe(true)

  await screen.findByText("Once upon a time")
  expect(posts).toHaveLength(1)
  expect(posts[0]).toMatchObject({ id: "chat-1", message: { role: "user", parts: [{ type: "text", text: "Tell me a story" }] } })
  expect(screen.getByText("Planning the answer.")).toBeTruthy()
})

test("a refreshed page replays the active run and rebuilds the answer", async () => {
  localStorage.setItem("resumable-chat-id", "chat-9")
  const userMessage = { id: "u1", role: "user", parts: [{ type: "text", text: "Count to three" }] }
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url === "/api/chats") return Response.json({ chats: [] })
      if (url === "/api/chats/chat-9") return Response.json({ id: "chat-9", title: "Count to three", messages: [userMessage], active: true })
      if (url === "/api/chat/chat-9/stream") return uiStream(reply("run-9", "1, 2, 3"))
      throw new Error(`unexpected fetch ${url}`)
    }),
  )
  render(<App />)

  await screen.findByText("Count to three")
  await screen.findByText("1, 2, 3")
  await waitFor(() => expect(screen.getByRole("status").textContent).toBe(""))
  expect(screen.getByRole("log", { name: "Conversation" }).textContent).toContain("Count to three")
})

test("the sidebar lists sessions and opens one", async () => {
  localStorage.setItem("resumable-chat-id", "chat-a")
  const say = (id: string, text: string) => ({ id, role: "user", parts: [{ type: "text", text }] })
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url === "/api/chats")
        return Response.json({
          chats: [
            { id: "chat-a", title: "Auth flow", updated_ms: Date.now() - 180_000, active: false },
            { id: "chat-b", title: "API refactor", updated_ms: Date.now() - 7_200_000, active: true },
          ],
        })
      if (url === "/api/chats/chat-a") return Response.json({ id: "chat-a", title: "Auth flow", messages: [say("a1", "Build the auth flow")], active: false })
      if (url === "/api/chats/chat-b") return Response.json({ id: "chat-b", title: "API refactor", messages: [say("b1", "Refactor the API")], active: false })
      if (url.endsWith("/stream")) return new Response(null, { status: 204 })
      throw new Error(`unexpected fetch ${url}`)
    }),
  )
  render(<App />)

  await screen.findByText("Build the auth flow")
  const nav = screen.getByRole("navigation", { name: "Sessions" })
  expect(nav.textContent).toContain("3m")
  expect(nav.textContent).toContain("2h")
  expect(screen.getByRole("button", { name: "Open session: Auth flow" }).getAttribute("aria-current")).toBe("page")

  screen.getByRole("button", { name: "Open session: API refactor" }).click()
  await screen.findByText("Refactor the API")
  expect(screen.getByRole("heading", { level: 1 }).textContent).toBe("API refactor")
  expect(localStorage.getItem("resumable-chat-id")).toBe("chat-b")
})
