import os
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import dotenv_values
from filelock import FileLock, Timeout


class ConnectorError(Exception):
    """Carries a fixed error code that can safely reach the MCP client."""

    def __init__(self, code: str, *, retry_after: int | None = None):
        super().__init__(code)
        self.code = code
        self.retry_after = retry_after


@dataclass(frozen=True)
class Settings:
    api_id: int
    api_hash: str = field(repr=False)
    session_path: Path
    database_path: Path
    openrouter_key: str = field(default="", repr=False)
    openrouter_model: str = ""
    interval: int = 300
    lookback_days: int = 1
    timezone: ZoneInfo = field(default_factory=lambda: ZoneInfo("Europe/Kyiv"))
    chat_ids: tuple[int, ...] = ()
    enable_send: bool = False

    @classmethod
    def load(cls) -> "Settings":
        env_path = Path(os.getenv("TELEGRAM_MCP_ENV", ".env")).expanduser().resolve()
        if "TELEGRAM_MCP_ENV" in os.environ and not env_path.is_file():
            raise ConnectorError("env_file_missing")
        env = {**dotenv_values(env_path, interpolate=False), **os.environ}

        def value(key: str, default: str = "") -> str:
            return (env.get(key, default) or "").strip()

        def path(key: str, default: str) -> Path:
            configured = Path(value(key, default) or default).expanduser()
            return (env_path.parent / configured).resolve()

        try:
            api_id = int(value("TELEGRAM_API_ID"))
            api_hash = value("TELEGRAM_API_HASH")
            interval = int(value("SYNC_INTERVAL_SECONDS", "300"))
            lookback = int(value("INITIAL_LOOKBACK_DAYS", "1"))
            tz = ZoneInfo(value("SUMMARY_TIMEZONE", "Europe/Kyiv"))
            chats = tuple(dict.fromkeys(
                int(item) for item in value("SYNC_CHAT_IDS").split(",") if item.strip()
            ))
            send = value("ENABLE_SEND", "false").lower()
            if (
                api_id <= 0 or not api_hash or interval < 1 or not 0 <= lookback <= 36500
                or send not in {"true", "false"}
                or any(not chat_id or abs(chat_id) >= 2**63 for chat_id in chats)
            ):
                raise ValueError
            session = path("TELEGRAM_SESSION_PATH", "data/telegram.session")
            if not str(session).endswith(".session"):
                session = session.with_name(session.name + ".session").resolve()
            database = path("DATABASE_PATH", "data/telegram.sqlite3")
            if database == session:
                raise ValueError
        except (ValueError, KeyError, OSError, OverflowError):
            raise ConnectorError("invalid_configuration") from None

        return cls(
            api_id, api_hash, session, database, value("OPENROUTER_API_KEY"),
            value("OPENROUTER_MODEL"), interval, lookback, tz, chats, send == "true",
        )


@contextmanager
def lock_paths(*paths: Path):
    """Hold OS-backed locks for the entire lifetime of the database and session."""
    with ExitStack() as stack:
        try:
            for path in sorted({path.resolve() for path in paths}):
                path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                stack.enter_context(FileLock(str(path) + ".lock", timeout=0))
        except Timeout:
            raise ConnectorError("instance_already_running") from None
        yield
