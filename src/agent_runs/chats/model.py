"""A chat: one OpenAI conversation, owned by one user, running at most one run at a time."""

from __future__ import annotations

from dataclasses import dataclass

from agent_runs.shared.errors import Conflict
from agent_runs.shared.ids import ChatId, ConversationId, OwnerId, RunId


class ChatBusy(Conflict): ...


@dataclass(frozen=True, slots=True)
class Chat:
    chat_id: ChatId
    owner: OwnerId
    conversation_id: ConversationId
    active_run_id: RunId | None
