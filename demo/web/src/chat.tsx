// From vercel-labs/ui examples/experiments/react/chat.tsx: ui-sdk ships no chat component yet.
import {
  createController,
  createStickToBottom,
  css,
  definePrimitive,
  live,
  type StickToBottomState,
} from "@ui-sdk/core"
import { createParts } from "@ui-sdk/react/primitive"

function createChatController() {
  return createController<{
    scrollToBottom: (options?: { behavior?: ScrollBehavior }) => void
  }>()
}

type ChatController = ReturnType<typeof createChatController>

type ChatOptions = {
  threshold?: number
  controller?: ChatController
}

type ChatRootState = StickToBottomState
type ChatJumpState = {
  visible: boolean
  unseen: boolean
}

const away = (state: StickToBottomState) => !state.following && !state.atBottom

const chat = /* @__PURE__ */ definePrimitive({
  name: "chat",
  options: { threshold: "number", controller: "value" },
  state: (_options: ChatOptions): StickToBottomState => ({
    following: true,
    unseen: false,
    atBottom: true,
  }),
  api: (context) => {
    const { store } = context
    const stick = createStickToBottom({
      threshold: context.options().threshold,
      onChange: (state) => store.set(state),
    })
    return {
      stick,
      scrollToBottom: (options?: { behavior?: ScrollBehavior }) =>
        stick.scrollToBottom(options),
    }
  },
  agent: { actions: ["scrollToBottom"] },
  slots: (slot) => ({
    root: slot<{}, ChatRootState>({ state: (state) => state }),
    log: slot({
      attrs: () => ({
        role: "log",
        "aria-live": "polite",
        tabindex: "0",
        style: css({ overflow: "auto", "overscroll-behavior": "contain" }),
      }),
      bind: (el, { api }) => api.stick.connect(el),
    }),
    jump: slot<{}, ChatJumpState>({
      state: (state) => ({ visible: away(state), unseen: state.unseen }),
      attrs: () => ({ type: "button" }),
      live: live<StickToBottomState, any, {}>((state) => ({
        "data-visible": away(state) ? "" : undefined,
        "data-unseen": state.unseen ? "" : undefined,
        tabindex: away(state) ? undefined : "-1",
        "aria-hidden": away(state) ? undefined : "true",
      })),
      press: ({ api }) => api.scrollToBottom({ behavior: "smooth" }),
    }),
    earlier: slot({
      attrs: () => ({ type: "button" }),
      press: ({ api }) => api.stick.prepend(),
    }),
  }),
})

const parts = createParts(chat, {
  root: "div",
  log: "div",
  jump: "button",
  earlier: "button",
})

const Chat = parts.Root

const ChatLog = parts.Log

const ChatJump = parts.Jump

const ChatEarlier = parts.Earlier

export {
  Chat,
  ChatEarlier,
  ChatJump,
  ChatLog,
  chat,
  createChatController,
  type ChatController,
  type ChatJumpState,
  type ChatOptions,
  type ChatRootState,
}
