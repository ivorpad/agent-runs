import * as React from "react"
import { useChat } from "@ai-sdk/react"
import { DefaultChatTransport, type UIMessage } from "ai"
import { Button } from "@ui-sdk/react/button"
import { Field, FieldLabel } from "@ui-sdk/react/field"
import { Textarea } from "@ui-sdk/react/textarea"
import { ArrowDown, ArrowUp, ChevronRight, LayoutGrid, Plus } from "lucide-react"
import { Streamdown } from "streamdown"
import { Chat, ChatJump, ChatLog, createChatController } from "./chat"

const CHAT_ID = "resumable-chat-id"

function storedChatId() {
  try {
    const id = localStorage.getItem(CHAT_ID)
    if (id) return id
    const fresh = crypto.randomUUID()
    localStorage.setItem(CHAT_ID, fresh)
    return fresh
  } catch {
    return crypto.randomUUID()
  }
}

type SavedChat = { id: string; title: string | null; messages: UIMessage[]; active: boolean }
type Session = { id: string; title: string; updated_ms: number; active: boolean }

const SESSIONS_REFRESH_MS = 5000 // how stale a background session's running dot may get

function rememberChat(id: string) {
  try {
    localStorage.setItem(CHAT_ID, id)
  } catch {
    // storage blocked: the session still works, it just won't be reopened after a refresh
  }
}

function App() {
  const [chatId, setChatId] = React.useState(storedChatId)
  const [saved, setSaved] = React.useState<SavedChat | null>(null)
  const [loadError, setLoadError] = React.useState<string | null>(null)
  const [sessions, setSessions] = React.useState<Session[]>([])

  const refreshSessions = React.useCallback(() => {
    fetch("/api/chats")
      .then((response) => (response.ok ? (response.json() as Promise<{ chats: Session[] }>) : { chats: [] }))
      .then(({ chats }) => setSessions(chats))
      .catch(() => {})
  }, [])

  React.useEffect(() => {
    refreshSessions()
    const timer = setInterval(refreshSessions, SESSIONS_REFRESH_MS)
    return () => clearInterval(timer)
  }, [refreshSessions])

  React.useEffect(() => {
    let current = true
    setSaved(null)
    fetch(`/api/chats/${encodeURIComponent(chatId)}`)
      .then((response) => {
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        return response.json() as Promise<SavedChat>
      })
      .then((chat) => current && setSaved(chat))
      .catch((error: Error) => current && setLoadError(error.message))
    return () => {
      current = false
    }
  }, [chatId])

  const openSession = (id: string) => {
    rememberChat(id)
    setChatId(id)
  }

  const listed = sessions.some((session) => session.id === chatId)
  const shown: Session[] = listed
    ? sessions
    : [{ id: chatId, title: "New session", updated_ms: Date.now(), active: false }, ...sessions]

  return (
    <div className="flex h-full">
      <Sidebar
        sessions={shown}
        selected={chatId}
        onOpen={openSession}
        onNew={() => openSession(crypto.randomUUID())}
        newDisabled={!listed}
      />
      <main className="flex min-w-0 flex-1 flex-col">
        {saved ? (
          <Conversation
            key={saved.id}
            saved={saved}
            title={shown.find((session) => session.id === chatId)?.title ?? "New session"}
            onActivity={refreshSessions}
          />
        ) : (
          <p role="status" className="m-auto text-sm text-muted-foreground">
            {loadError ? `Couldn't load the chat: ${loadError}` : "Loading chat…"}
          </p>
        )}
      </main>
    </div>
  )
}

function ago(ms: number) {
  const seconds = Math.max(0, Math.round((Date.now() - ms) / 1000))
  if (seconds < 60) return "now"
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m`
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h`
  return `${Math.floor(seconds / 86400)}d`
}

function Sidebar({
  sessions,
  selected,
  onOpen,
  onNew,
  newDisabled,
}: {
  sessions: Session[]
  selected: string
  onOpen: (id: string) => void
  onNew: () => void
  newDisabled: boolean
}) {
  return (
    <nav aria-label="Sessions" className="hidden w-56 shrink-0 flex-col border-r sm:flex">
      <div className="flex h-12 items-center justify-between px-4">
        <span className="text-[11px] font-medium uppercase tracking-wider text-muted-foreground">Sessions</span>
        <Button
          aria-label="New session"
          onClick={onNew}
          disabled={newDisabled}
          className="inline-flex size-6 items-center justify-center rounded-md bg-secondary text-muted-foreground transition hover:text-foreground disabled:opacity-40"
        >
          <Plus className="size-3.5" aria-hidden="true" />
        </Button>
      </div>
      <ul className="flex flex-col gap-0.5 overflow-y-auto px-2 pb-4">
        {sessions.map((session) => {
          const current = session.id === selected
          return (
            <li key={session.id}>
              <Button
                aria-label={`Open session: ${session.title}`}
                aria-current={current ? "page" : undefined}
                onClick={() => onOpen(session.id)}
                className={`flex w-full items-center gap-2 rounded-lg px-3 py-2 text-left text-sm transition ${
                  current ? "bg-secondary text-foreground" : "text-muted-foreground hover:bg-accent/50 hover:text-foreground"
                }`}
              >
                <span className="min-w-0 flex-1 truncate">{session.title}</span>
                {session.active && (
                  <span className="size-1.5 shrink-0 animate-pulse rounded-full bg-green-500" aria-hidden="true" />
                )}
                <span className="shrink-0 text-xs text-muted-foreground">{ago(session.updated_ms)}</span>
              </Button>
            </li>
          )
        })}
      </ul>
    </nav>
  )
}

function statusText(status: string, reattached: boolean) {
  if (status === "submitted") return reattached ? "Reattached · waiting for the model" : "Waiting for the model"
  if (status === "streaming") return reattached ? "Reattached after refresh · streaming" : "Streaming"
  if (status === "error") return "Something went wrong"
  return ""
}

function Conversation({ saved, title, onActivity }: { saved: SavedChat; title: string; onActivity: () => void }) {
  const [controller] = React.useState(createChatController)
  const [draft, setDraft] = React.useState("")
  const [transport] = React.useState(
    () =>
      new DefaultChatTransport({
        api: "/api/chat",
        prepareSendMessagesRequest: ({ id, messages }) => ({ body: { id, message: messages[messages.length - 1] } }),
      }),
  )
  const { messages, sendMessage, status, error } = useChat({
    id: saved.id,
    messages: saved.messages,
    resume: true,
    transport,
  })
  const busy = status === "submitted" || status === "streaming"
  React.useEffect(onActivity, [status, onActivity])
  const waitingForReply = busy && messages[messages.length - 1]?.role === "user"
  const status_ = statusText(status, saved.active)

  const send = () => {
    const text = draft.trim()
    if (!text || busy) return
    setDraft("")
    controller.scrollToBottom()
    void sendMessage({ text })
  }

  return (
    <>
      <header className="flex h-12 shrink-0 items-center gap-2 border-b px-4 text-sm">
        <LayoutGrid className="size-4 text-muted-foreground" aria-hidden="true" />
        <span className="font-medium">agent-runs</span>
        <span className="text-muted-foreground/50">/</span>
        <h1 className="min-w-0 truncate text-muted-foreground">{title}</h1>
        <span
          className={`size-2 shrink-0 rounded-full ${busy ? "animate-pulse bg-green-500" : "bg-muted-foreground/40"}`}
          aria-hidden="true"
        />
        <p role="status" className="min-w-0 flex-1 truncate text-xs text-muted-foreground">
          {status_}
          {error ? ` · ${error.message}` : ""}
        </p>
        {busy && (
          <Button
            aria-label="Stop the run"
            onClick={() => void fetch(`/api/chat/${encodeURIComponent(saved.id)}/stop`, { method: "POST" })}
            className="rounded-full bg-secondary px-2.5 py-0.5 text-xs text-foreground transition hover:bg-accent"
          >
            Stop
          </Button>
        )}
      </header>

      <Chat controller={controller} className="relative flex min-h-0 flex-1 flex-col">
        <ChatLog aria-label="Conversation" className="h-full outline-none">
          <div className="mx-auto max-w-3xl px-4 py-8">
            <div className="space-y-6">
              {messages.length === 0 && (
                <div className="flex min-h-[40vh] items-center justify-center">
                  <p className="text-sm text-muted-foreground">
                    Ask for something long, then refresh the page while it's still writing.
                  </p>
                </div>
              )}
              {messages.map((message, index) => (
                <Message
                  key={message.id}
                  message={message}
                  streaming={busy && index === messages.length - 1 && message.role === "assistant"}
                />
              ))}
              {waitingForReply && <ThinkingIndicator />}
            </div>
          </div>
        </ChatLog>
        <ChatJump
          aria-label="Jump to latest"
          className="absolute bottom-4 left-1/2 inline-flex size-9 -translate-x-1/2 items-center justify-center rounded-full bg-secondary text-secondary-foreground opacity-0 shadow-sm transition hover:bg-accent data-[visible]:opacity-100 [&:not([data-visible])]:pointer-events-none"
        >
          <ArrowDown className="size-4" aria-hidden="true" />
          <span
            data-slot="chat-unseen"
            aria-hidden="true"
            className="absolute right-1.5 top-1.5 hidden size-2 rounded-full bg-primary [[data-unseen]>&]:block"
          />
        </ChatJump>
      </Chat>

      <div className="shrink-0 p-4 pb-2 sm:pb-8">
        <form
          className="mx-auto max-w-3xl overflow-hidden rounded-2xl bg-muted"
          onSubmit={(event) => {
            event.preventDefault()
            send()
          }}
        >
          <Field name="message" className="block px-4 pt-3">
            <FieldLabel className="sr-only">Message</FieldLabel>
            <Textarea
              autoResize
              submitShortcut="enter"
              rows={1}
              value={draft}
              onValueChange={setDraft}
              placeholder="Ask for something long, then refresh mid-answer…"
              disabled={busy}
              className="max-h-48 min-h-6 w-full resize-none overflow-y-auto bg-transparent text-foreground placeholder:text-muted-foreground focus:outline-none disabled:opacity-60"
            />
          </Field>
          <div className="flex items-center justify-between gap-2 px-3 pb-2 pt-1">
            <span className="px-1 text-xs text-muted-foreground">gpt-6-luna · agent-runs on AWS</span>
            <Button
              type="submit"
              aria-label="Send"
              disabled={busy || !draft.trim()}
              data-agent-confirm="Starts a paid model run with this message"
              className="inline-flex size-8 items-center justify-center rounded-full bg-primary text-primary-foreground transition hover:bg-primary/90 disabled:opacity-30"
            >
              <ArrowUp className="size-4" aria-hidden="true" />
            </Button>
          </div>
        </form>
      </div>
    </>
  )
}

function ThinkingIndicator() {
  return (
    <div className="inline-flex items-center gap-2 py-px text-sm text-muted-foreground">
      <span className="flex size-3.5 items-center justify-center">
        <span className="inline-block size-2 animate-pulse rounded-full bg-muted-foreground" />
      </span>
      <span className="leading-none">Thinking…</span>
    </div>
  )
}

function Message({ message, streaming }: { message: UIMessage; streaming: boolean }) {
  const text = message.parts.map((part) => (part.type === "text" ? part.text : "")).join("")

  if (message.role === "user") {
    return (
      <div className="flex justify-end">
        <div className="w-fit min-w-0 max-w-[80%] rounded-3xl bg-secondary px-4 py-2">
          <p className="whitespace-pre-wrap break-words">{text}</p>
        </div>
      </div>
    )
  }

  const reasoning = message.parts.filter((part) => part.type === "reasoning" && part.text)
  const thinking = streaming && !text
  return (
    <div className="flex flex-col gap-2">
      {reasoning.map((part, index) => (
        <details key={`reasoning-${index}`} open={thinking} className="group text-sm text-muted-foreground">
          <summary className="inline-flex cursor-pointer list-none items-center gap-1 hover:text-foreground">
            <ChevronRight className="size-3.5 transition-transform group-open:rotate-90" aria-hidden="true" />
            {thinking ? "Thinking…" : "Thought"}
          </summary>
          <div className="mt-1 whitespace-pre-wrap border-l pl-3">{part.type === "reasoning" ? part.text : ""}</div>
        </details>
      ))}
      {text ? (
        <Streamdown className="min-w-0 break-words" isAnimating={streaming}>
          {text}
        </Streamdown>
      ) : (
        streaming && <ThinkingIndicator />
      )}
    </div>
  )
}

export { App }
