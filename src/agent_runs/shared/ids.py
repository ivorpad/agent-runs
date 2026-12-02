"""Identifiers shared across contexts. Distinct types so a chat id can't be passed as a run id."""

from typing import NewType

OwnerId = NewType("OwnerId", str)
ChatId = NewType("ChatId", str)
RunId = NewType("RunId", str)
ConversationId = NewType("ConversationId", str)
