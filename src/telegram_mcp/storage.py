import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from .config import ConnectorError
from .telegram import Message


SCHEMA = """
CREATE TABLE IF NOT EXISTS identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    account_id INTEGER NOT NULL,
    timezone TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sync_state (
    chat_id INTEGER PRIMARY KEY,
    checkpoint INTEGER NOT NULL DEFAULT 0,
    initial_cutoff TEXT NOT NULL,
    initial_upper INTEGER,
    initial_done INTEGER NOT NULL DEFAULT 0,
    last_success TEXT
);
CREATE TABLE IF NOT EXISTS messages (
    chat_id INTEGER NOT NULL REFERENCES sync_state(chat_id),
    message_id INTEGER NOT NULL,
    timestamp_utc TEXT NOT NULL,
    local_date TEXT NOT NULL,
    text TEXT NOT NULL,
    kind TEXT NOT NULL,
    sender_id INTEGER,
    processed INTEGER NOT NULL DEFAULT 0,
    batch_id INTEGER,
    PRIMARY KEY (chat_id, message_id)
);
CREATE INDEX IF NOT EXISTS pending_messages
    ON messages(chat_id, local_date, batch_id, message_id) WHERE processed = 0;
CREATE TABLE IF NOT EXISTS daily_summaries (
    chat_id INTEGER NOT NULL REFERENCES sync_state(chat_id),
    local_date TEXT NOT NULL,
    content TEXT NOT NULL,
    revision INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (chat_id, local_date)
);
CREATE TABLE IF NOT EXISTS sync_status (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    last_attempt TEXT,
    last_success TEXT,
    last_result TEXT
);
"""


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Checkpoint:
    message_id: int
    initial_cutoff: datetime
    initial_upper: int | None
    initial_done: bool


@dataclass(frozen=True)
class Batch:
    chat_id: int
    date: str
    id: int
    messages: list[Message]


class Storage:
    def __init__(self, path: Path, account_id: int, zone: ZoneInfo):
        self.zone = zone
        self.db = sqlite3.connect(path, timeout=5, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        try:
            self.db.execute("PRAGMA busy_timeout = 5000")
            self.db.execute("PRAGMA journal_mode = WAL")
            self.db.execute("PRAGMA synchronous = FULL")
            self.db.execute("PRAGMA foreign_keys = ON")
            self.db.executescript(SCHEMA)
            with self.transaction():
                self.db.execute(
                    "INSERT OR IGNORE INTO identity VALUES (1, ?, ?)", (account_id, zone.key),
                )
                identity = self.db.execute(
                    "SELECT account_id, timezone FROM identity WHERE singleton = 1",
                ).fetchone()
                if identity["account_id"] != account_id:
                    raise ConnectorError("database_account_mismatch")
                if identity["timezone"] != zone.key:
                    raise ConnectorError("database_timezone_mismatch")
                self.db.execute("INSERT OR IGNORE INTO sync_status (singleton) VALUES (1)")
        except BaseException:
            self.close()
            raise

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def close(self):
        self.db.close()

    def checkpoint(self, chat_id: int, cutoff: datetime) -> Checkpoint:
        with self.transaction():
            self.db.execute(
                "INSERT OR IGNORE INTO sync_state (chat_id, initial_cutoff) VALUES (?, ?)",
                (chat_id, cutoff.isoformat()),
            )
            row = self.db.execute(
                "SELECT * FROM sync_state WHERE chat_id = ?", (chat_id,),
            ).fetchone()
        return Checkpoint(
            row["checkpoint"], datetime.fromisoformat(row["initial_cutoff"]),
            row["initial_upper"], bool(row["initial_done"]),
        )

    def set_initial_upper(self, chat_id: int, through: int):
        self.db.execute(
            "UPDATE sync_state SET initial_upper = ? WHERE chat_id = ?", (through, chat_id),
        )

    def commit_page(
        self, chat_id: int, page: list[Message], cutoff: datetime | None,
    ) -> int:
        rows = [
            (
                chat_id, message.id, message.timestamp.isoformat(),
                message.timestamp.astimezone(self.zone).date().isoformat(),
                message.text, message.kind, message.sender_id,
            )
            for message in page
            if cutoff is None or message.timestamp >= cutoff
        ]
        with self.transaction():
            inserted = self.db.executemany(
                """INSERT INTO messages
                   (chat_id, message_id, timestamp_utc, local_date, text, kind, sender_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(chat_id, message_id) DO NOTHING""",
                rows,
            ).rowcount
            self.db.execute(
                "UPDATE sync_state SET checkpoint = max(checkpoint, ?) WHERE chat_id = ?",
                (page[-1].id, chat_id),
            )
        return inserted

    def finish_scan(self, chat_id: int):
        self.db.execute(
            "UPDATE sync_state SET initial_done = 1, last_success = ? WHERE chat_id = ?",
            (utc_now().isoformat(), chat_id),
        )

    def pending_days(self, chat_id: int) -> list[str]:
        return [
            row[0] for row in self.db.execute(
                """SELECT DISTINCT local_date FROM messages
                   WHERE chat_id = ? AND processed = 0 ORDER BY local_date""", (chat_id,),
            )
        ]

    def claim_batch(self, chat_id: int, day: str, limit: int = 20) -> Batch | None:
        with self.transaction():
            pending = self.db.execute(
                """SELECT batch_id FROM messages WHERE chat_id = ? AND local_date = ?
                   AND processed = 0 AND batch_id IS NOT NULL LIMIT 1""", (chat_id, day),
            ).fetchone()
            if pending is not None:
                batch_id = pending["batch_id"]
                rows = self.db.execute(
                    """SELECT * FROM messages WHERE chat_id = ? AND local_date = ?
                       AND batch_id = ? AND processed = 0 ORDER BY message_id""",
                    (chat_id, day, batch_id),
                ).fetchall()
            else:
                rows = []
                characters = 0
                for row in self.db.execute(
                    """SELECT * FROM messages WHERE chat_id = ? AND local_date = ?
                       AND processed = 0 ORDER BY message_id LIMIT ?""", (chat_id, day, limit),
                ):
                    characters += len(row["text"])
                    if rows and characters > 18_000:
                        break
                    rows.append(row)
                if not rows:
                    return None
                batch_id = rows[0]["message_id"]
                self.db.executemany(
                    "UPDATE messages SET batch_id = ? WHERE chat_id = ? AND message_id = ?",
                    ((batch_id, chat_id, row["message_id"]) for row in rows),
                )
        return Batch(chat_id, day, batch_id, [
            Message(
                row["message_id"], datetime.fromisoformat(row["timestamp_utc"]),
                row["text"], row["kind"], row["sender_id"],
            )
            for row in rows
        ])

    def finish_batch(self, batch: Batch, summary: dict | None) -> bool:
        with self.transaction():
            updated = self.db.execute(
                """UPDATE messages SET processed = 1
                   WHERE chat_id = ? AND local_date = ? AND batch_id = ? AND processed = 0""",
                (batch.chat_id, batch.date, batch.id),
            ).rowcount
            if updated == 0:
                return False
            if updated != len(batch.messages):
                raise ConnectorError("summary_batch_mismatch")
            if summary is not None:
                self.db.execute(
                    """INSERT INTO daily_summaries VALUES (?, ?, ?, 1, ?)
                       ON CONFLICT(chat_id, local_date) DO UPDATE SET
                       revision = revision + 1, content = excluded.content,
                       updated_at = excluded.updated_at""",
                    (batch.chat_id, batch.date, json.dumps(summary, ensure_ascii=False),
                     utc_now().isoformat()),
                )
        return True

    def summary(self, chat_id: int, day: str) -> dict | None:
        row = self.db.execute(
            "SELECT * FROM daily_summaries WHERE chat_id = ? AND local_date = ?", (chat_id, day),
        ).fetchone()
        if row is None:
            return None
        return {
            "chat_id": chat_id, "date": day, "revision": row["revision"],
            "updated_at": row["updated_at"], "summary": json.loads(row["content"]),
        }

    def record_attempt(self, started: str):
        self.db.execute("UPDATE sync_status SET last_attempt = ? WHERE singleton = 1", (started,))

    def record_result(self, result: dict):
        self.db.execute(
            """UPDATE sync_status SET last_result = ?, last_success = coalesce(?, last_success)
               WHERE singleton = 1""",
            (
                json.dumps(result),
                result["finished_at"] if result["status"] == "ok" else None,
            ),
        )

    def pending_count(self, chat_ids: tuple[int, ...]) -> int:
        return sum(
            self.db.execute(
                "SELECT count(*) FROM messages WHERE processed = 0 AND chat_id = ?", (chat_id,),
            ).fetchone()[0]
            for chat_id in chat_ids
        )

    def status(self, chat_ids: tuple[int, ...]) -> dict:
        row = self.db.execute("SELECT * FROM sync_status WHERE singleton = 1").fetchone()
        return {
            "last_attempt": row["last_attempt"], "last_success": row["last_success"],
            "last_result": json.loads(row["last_result"]) if row["last_result"] else None,
            "pending_messages": self.pending_count(chat_ids),
        }
