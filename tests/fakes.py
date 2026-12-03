import json
from datetime import datetime, timezone

from telegram_mcp.config import ConnectorError, Settings
from telegram_mcp.telegram import Message


GROUP = -1001234567890
DM = 321
NOW = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)


def settings_for(path, **overrides):
    defaults = {
        "api_id": 123, "api_hash": "not-a-real-key", "session_path": path / "test.session",
        "database_path": path / "test.sqlite3", "chat_ids": (GROUP, DM),
    }
    return Settings(**(defaults | overrides))


def message(message_id, text="Approved", at=NOW):
    return Message(message_id, at, text)


class FakeTelegram:
    def __init__(self, chats=None):
        self.chats = chats or {}
        self.failed_after = {}
        self.flood_chats = set()
        self.scans = []
        self.entered = None
        self.release = None
        self.sent = []

    async def latest_id(self, chat_id):
        if chat_id in self.flood_chats:
            raise ConnectorError("telegram_flood_wait", retry_after=60)
        return max((item.id for item in self.chats.get(chat_id, [])), default=0)

    async def history(self, chat_id, after, through):
        self.scans.append((chat_id, after, through))
        if self.entered:
            self.entered.set()
            await self.release.wait()
        messages = [item for item in self.chats.get(chat_id, []) if after < item.id <= through]
        for index, item in enumerate(sorted(messages, key=lambda item: item.id)):
            if index == self.failed_after.get(chat_id):
                raise ConnectorError("telegram_chat_unavailable")
            yield item

    async def list_chats(self, limit, cursor):
        chats = [
            {"chat_id": GROUP, "title": "Test group", "type": "group"},
            {"chat_id": DM, "title": "Test DM", "type": "dm"},
        ]
        return {
            "chats": chats[cursor:cursor + limit],
            "next_cursor": cursor + limit if cursor + limit < len(chats) else None,
        }

    async def recent(self, chat_id, limit, before_id):
        messages = [
            item for item in self.chats.get(chat_id, [])
            if before_id is None or item.id < before_id
        ]
        return sorted(messages, key=lambda item: item.id, reverse=True)[:limit]

    async def send(self, chat_id, text):
        message_id = await self.latest_id(chat_id) + 1
        self.sent.append((chat_id, text))
        self.chats.setdefault(chat_id, []).append(message(message_id, text))
        return message_id


def empty_summary():
    return {
        "overview": "", "overview_message_ids": [], "decisions": [], "action_items": [],
        "open_questions": [], "important_updates": [], "noise_only": True,
    }


class FakeLLM:
    def __init__(self, failures=()):
        self.failures = list(failures)
        self.calls = []

    async def generate(self, batch, prior):
        self.calls.append((batch.chat_id, batch.date, batch.id, list(batch.messages), prior))
        if self.failures:
            failure = self.failures.pop(0)
            if isinstance(failure, Exception):
                raise failure
            return failure
        evidence = [item for item in batch.messages if item.text.lower() not in ("hi", "thanks", "")]
        if not evidence:
            return json.dumps(empty_summary())
        result = prior or empty_summary()
        result["noise_only"] = False
        result["overview"] = evidence[-1].text
        result["overview_message_ids"] = [evidence[-1].id]
        result["decisions"] += [
            {"text": item.text, "message_ids": [item.id]} for item in evidence
        ]
        return json.dumps(result)
