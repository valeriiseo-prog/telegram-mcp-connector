import asyncio
import sqlite3
import time
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta

from typing import Protocol

from .config import ConnectorError, Settings
from .storage import Storage, utc_now
from .summaries import Summarizer, process_batch
from .telegram import Message


class HistorySource(Protocol):
    async def latest_id(self, chat_id: int) -> int: ...
    def history(self, chat_id: int, after: int, through: int) -> AsyncIterator[Message]: ...


class Sync:
    def __init__(
        self, settings: Settings, storage: Storage, telegram: HistorySource, summarizer: Summarizer,
        *, page_size: int = 100, clock: Callable[[], datetime] = utc_now,
    ):
        self.settings = settings
        self.storage = storage
        self.telegram = telegram
        self.summarizer = summarizer
        self.page_size = page_size
        self.clock = clock
        self.lock = asyncio.Lock()
        self.flood_until: dict[int, float] = {}

    async def _scan(self, chat_id: int, cutoff: datetime, result: dict):
        state = self.storage.checkpoint(chat_id, cutoff)
        through = state.initial_upper if not state.initial_done else None
        if through is None:
            through = await self.telegram.latest_id(chat_id)
            if not state.initial_done:
                self.storage.set_initial_upper(chat_id, through)
        if through > state.message_id:
            page = []
            previous_id = state.message_id
            async for message in self.telegram.history(chat_id, previous_id, through):
                if not previous_id < message.id <= through:
                    raise ConnectorError("telegram_history_out_of_order")
                page.append(message)
                previous_id = message.id
                if len(page) >= self.page_size:
                    result["new_messages"] += self.storage.commit_page(
                        chat_id, page, None if state.initial_done else state.initial_cutoff,
                    )
                    page = []
            if page:
                result["new_messages"] += self.storage.commit_page(
                    chat_id, page, None if state.initial_done else state.initial_cutoff,
                )
        self.storage.finish_scan(chat_id)

    async def _fetch(self, chat_id: int, cutoff: datetime, result: dict):
        remaining = self.flood_until.get(chat_id, 0) - time.monotonic()
        if remaining > 0:
            raise ConnectorError("telegram_flood_wait", retry_after=max(1, int(remaining)))
        for attempt in range(3):
            try:
                await self._scan(chat_id, cutoff, result)
                return
            except ConnectorError as exc:
                delay = exc.retry_after
                if delay is not None and delay > 0:
                    self.flood_until[chat_id] = time.monotonic() + delay
                if attempt == 2:
                    raise
                if exc.code == "telegram_unavailable":
                    await asyncio.sleep(2**attempt)
                elif exc.code == "telegram_flood_wait" and delay is not None and 0 <= delay <= 5:
                    await asyncio.sleep(max(1, delay))
                else:
                    raise

    async def _summarize(self, result: dict):
        for chat_id in self.settings.chat_ids:
            for day in self.storage.pending_days(chat_id):
                while batch := self.storage.claim_batch(chat_id, day):
                    try:
                        if await process_batch(self.storage, self.summarizer, batch):
                            result["summary_updates"] += 1
                        result["processed_messages"] += len(batch.messages)
                        result["completed_batches"] += 1
                    except ConnectorError as exc:
                        result["errors"].append({
                            "stage": "summary", "chat_id": chat_id, "date": day, "code": exc.code,
                        })
                        if exc.code.startswith("openrouter_") and exc.code != "openrouter_invalid_response":
                            return
                        break
                    except sqlite3.Error:
                        result["errors"].append({
                            "stage": "summary", "chat_id": chat_id, "date": day,
                            "code": "storage_error",
                        })
                        break

    async def run(self, source: str = "manual") -> dict:
        if self.lock.locked():
            return {"status": "already_running"}
        async with self.lock:
            started = self.clock()
            self.storage.record_attempt(started.isoformat())
            result = {
                "status": "ok", "source": source, "started_at": started.isoformat(),
                "chats_scanned": 0, "new_messages": 0, "completed_batches": 0,
                "processed_messages": 0, "summary_updates": 0, "errors": [],
            }
            cutoff = started - timedelta(days=self.settings.lookback_days)
            for chat_id in self.settings.chat_ids:
                try:
                    await self._fetch(chat_id, cutoff, result)
                    result["chats_scanned"] += 1
                except ConnectorError as exc:
                    error = {"stage": "fetch", "chat_id": chat_id, "code": exc.code}
                    if exc.retry_after is not None:
                        error["retry_after_seconds"] = exc.retry_after
                    result["errors"].append(error)
                except sqlite3.Error:
                    result["errors"].append({
                        "stage": "fetch", "chat_id": chat_id, "code": "storage_error",
                    })
            await self._summarize(result)
            result["pending_messages"] = self.storage.pending_count(self.settings.chat_ids)
            result["status"] = "partial" if result["errors"] else "ok"
            result["finished_at"] = self.clock().isoformat()
            self.storage.record_result(result)
            return result

    def status(self) -> dict:
        return {**self.storage.status(self.settings.chat_ids), "running": self.lock.locked()}
