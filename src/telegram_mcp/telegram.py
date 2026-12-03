import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime, timezone

from telethon import TelegramClient, errors, types

from .config import ConnectorError, Settings


@dataclass(frozen=True)
class Message:
    id: int
    timestamp: datetime
    text: str
    kind: str = "text"
    sender_id: int | None = None

    @classmethod
    def from_telegram(cls, item) -> "Message":
        text = item.raw_text or ""
        kind = "service" if item.action else "media" if item.media else "text"
        return cls(item.id, item.date.astimezone(timezone.utc), text, kind, item.sender_id)

    def to_result(self) -> dict:
        return {
            "id": self.id, "timestamp_utc": self.timestamp.isoformat(),
            "text": self.text, "kind": self.kind,
        }


def telegram_client(settings: Settings, *, receive_updates: bool = False) -> TelegramClient:
    return TelegramClient(
        str(settings.session_path), settings.api_id, settings.api_hash,
        receive_updates=receive_updates, request_retries=0, connection_retries=2,
        retry_delay=1, flood_sleep_threshold=0, raise_last_call_error=True,
        timeout=10, auto_reconnect=False,
    )


def error_code(exc: Exception) -> ConnectorError:
    if isinstance(exc, errors.FloodError):
        return ConnectorError("telegram_flood_wait", retry_after=getattr(exc, "seconds", None))
    if isinstance(exc, (OSError, TimeoutError, errors.ServerError, errors.TimedOutError)):
        return ConnectorError("telegram_unavailable")
    if isinstance(exc, (errors.UnauthorizedError, errors.AuthKeyError)):
        return ConnectorError("telegram_login_required")
    if isinstance(exc, (ValueError, errors.BadRequestError, errors.ForbiddenError)):
        return ConnectorError("telegram_chat_unavailable")
    return ConnectorError("telegram_error")


def peer_kind(entity) -> str | None:
    if isinstance(entity, types.User) and not entity.deleted:
        return "dm"
    if isinstance(entity, types.Chat) or (
        isinstance(entity, types.Channel) and (entity.megagroup or entity.gigagroup)
    ):
        return "group"
    return None


class Telegram:
    def __init__(self, client: TelegramClient):
        self.client = client
        self.peers: dict[int, types.TypeInputPeer] = {}
        self.connect_lock = asyncio.Lock()
        self.send_lock = asyncio.Lock()

    async def account_id(self) -> int:
        try:
            await self._connect()
            account = await self.client.get_me()
            if account is None or account.bot:
                raise ConnectorError("telegram_user_login_required")
            return account.id
        except (errors.RPCError, OSError, ValueError) as exc:
            raise error_code(exc) from None

    async def _connect(self):
        if not self.client.is_connected():
            async with self.connect_lock:
                if not self.client.is_connected():
                    await self.client.connect()

    async def _peer(self, chat_id: int):
        if chat_id not in self.peers:
            try:
                peer = await self.client.get_input_entity(chat_id)
            except ValueError:
                async for dialog in self.client.iter_dialogs(ignore_migrated=True):
                    if dialog.id == chat_id:
                        peer = dialog.input_entity
                        break
                else:
                    raise ConnectorError("telegram_chat_unavailable") from None
            entity = await self.client.get_entity(peer)
            if peer_kind(entity) is None or getattr(entity, "migrated_to", None):
                raise ConnectorError("telegram_chat_unsupported")
            self.peers[chat_id] = peer
        return self.peers[chat_id]

    async def list_chats(self, limit: int, cursor: int = 0) -> dict:
        try:
            async with asyncio.timeout(90):
                await self._connect()
                chats = []
                skipped = 0
                async for dialog in self.client.iter_dialogs(ignore_migrated=True):
                    kind = peer_kind(dialog.entity)
                    if kind is None:
                        continue
                    if skipped < cursor:
                        skipped += 1
                        continue
                    self.peers[dialog.id] = dialog.input_entity
                    chats.append({"chat_id": dialog.id, "type": kind, "title": dialog.name or ""})
                    if len(chats) > limit:
                        break
                return {
                    "chats": chats[:limit],
                    "next_cursor": cursor + limit if len(chats) > limit else None,
                }
        except (errors.RPCError, OSError, ValueError) as exc:
            raise error_code(exc) from None

    async def recent(self, chat_id: int, limit: int, before_id: int | None) -> list[Message]:
        try:
            async with asyncio.timeout(30):
                await self._connect()
                peer = await self._peer(chat_id)
                return [
                    Message.from_telegram(item) async for item in
                    self.client.iter_messages(peer, limit=limit, offset_id=before_id or 0)
                ]
        except (errors.RPCError, OSError, ValueError) as exc:
            raise error_code(exc) from None

    async def latest_id(self, chat_id: int) -> int:
        messages = await self.recent(chat_id, 1, None)
        return messages[0].id if messages else 0

    async def history(self, chat_id: int, after: int, through: int) -> AsyncIterator[Message]:
        try:
            async with asyncio.timeout(30):
                await self._connect()
                peer = await self._peer(chat_id)
            iterator = self.client.iter_messages(
                peer, min_id=after, max_id=through + 1, reverse=True, wait_time=1,
            )
            async_iterator = aiter(iterator)
            while True:
                try:
                    async with asyncio.timeout(30):
                        item = await anext(async_iterator)
                except StopAsyncIteration:
                    return
                # Keep the exclusive lower bound even if a server repeats an offset.
                if item.id > after:
                    yield Message.from_telegram(item)
        except (errors.RPCError, OSError, ValueError) as exc:
            raise error_code(exc) from None

    async def send(self, chat_id: int, text: str) -> int:
        async with self.send_lock:
            try:
                async with asyncio.timeout(30):
                    await self._connect()
                    peer = await self._peer(chat_id)
            except (errors.RPCError, OSError, ValueError) as exc:
                raise error_code(exc) from None

            try:
                async with asyncio.timeout(30):
                    sent = await self.client.send_message(
                        peer, text, parse_mode=None, link_preview=False,
                    )
                return sent.id
            except (errors.BadRequestError, errors.ForbiddenError, errors.FloodError) as exc:
                raise error_code(exc) from None
            except (errors.RPCError, OSError, ValueError, AttributeError):
                raise ConnectorError("send_outcome_unknown_check_chat_before_retry") from None
