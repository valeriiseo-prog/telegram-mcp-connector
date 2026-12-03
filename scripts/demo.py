"""Run a real group + DM demo through MCP stdio. Requires approved test data."""
import argparse
import asyncio
import json
import os
import sqlite3
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from telegram_mcp.config import ConnectorError, Settings
from telegram_mcp.diagnostics import quiet_dependencies


DEMO_TEXT = "Connector demo decision: the approved test rollout is ready for review."
TOOLS = {
    "list_chats", "get_messages", "send_message", "sync_now",
    "get_sync_status", "get_daily_summary",
}
ENV_KEYS = {
    "TELEGRAM_API_ID", "TELEGRAM_API_HASH", "TELEGRAM_SESSION_PATH", "TELEGRAM_MCP_ENV",
    "OPENROUTER_API_KEY", "OPENROUTER_MODEL", "DATABASE_PATH", "SYNC_INTERVAL_SECONDS",
    "INITIAL_LOOKBACK_DAYS", "SUMMARY_TIMEZONE", "SYNC_CHAT_IDS", "ENABLE_SEND",
}


class DemoError(Exception):
    """A fixed diagnostic that contains no chat contents."""


def event(step: str, **fields):
    print(json.dumps({
        "at_utc": datetime.now(timezone.utc).isoformat(), "step": step, **fields,
    }, ensure_ascii=False), flush=True)


async def call(session: ClientSession, name: str, **arguments) -> dict:
    result = await session.call_tool(name, arguments)
    if result.isError or result.structuredContent is None:
        raise DemoError(f"{name}_failed")
    return result.structuredContent


async def dialogs(session: ClientSession):
    cursor = 0
    while cursor is not None:
        page = await call(session, "list_chats", limit=100, cursor=cursor)
        for chat in page["chats"]:
            yield chat
        cursor = page["next_cursor"]


async def sync(session: ClientSession, step: str) -> dict:
    result = await call(session, "sync_now")
    while result["status"] == "already_running":
        await asyncio.sleep(1)
        result = await call(session, "sync_now")
    keys = (
        "status", "source", "started_at", "finished_at", "chats_scanned", "new_messages",
        "processed_messages", "summary_updates", "pending_messages",
    )
    event(step, **{key: result[key] for key in keys}, errors=[error["code"] for error in result["errors"]])
    if result["status"] != "ok" or result["chats_scanned"] != 2:
        raise DemoError(f"{step}_incomplete")
    return result


def stored_counts(path: Path) -> tuple[int, int, int]:
    uri = path.resolve().as_uri() + "?mode=ro"
    db = sqlite3.connect(uri, uri=True)
    try:
        return db.execute("""
            SELECT (SELECT count(*) FROM messages),
                   (SELECT count(*) FROM (
                       SELECT 1 FROM messages GROUP BY chat_id, message_id HAVING count(*) > 1
                   )),
                   (SELECT count(*) FROM daily_summaries)
        """).fetchone()
    finally:
        db.close()


async def verify(session: ClientSession, settings: Settings, args):
    target = {args.group: "group", args.dm: "dm"}
    seen = {}
    async for chat in dialogs(session):
        if chat["chat_id"] in target:
            seen[chat["chat_id"]] = chat["type"]
            if seen == target:
                break
    if seen != target:
        raise DemoError("test_group_and_dm_not_found")
    for chat_id, kind in target.items():
        page = await call(session, "get_messages", chat_id=chat_id, limit=5)
        event("read_messages", chat_type=kind, returned=len(page["messages"]))
        if not page["messages"]:
            raise DemoError("test_chat_needs_seed_messages")

    initial = await sync(session, "initial_sync")
    if initial["new_messages"] < 2:
        raise DemoError("initial_sync_needs_fresh_database_and_seed_messages")
    for chat_id, kind in target.items():
        record = await call(session, "get_daily_summary", date=args.date, chat_id=chat_id)
        if record["status"] != "found" or not record["summary"]["overview"]:
            raise DemoError("seed_summary_missing_for_demo_date")
        event("read_summary", chat_type=kind, date=args.date, revision=record["revision"])

    before = stored_counts(settings.database_path)
    repeat = await sync(session, "unchanged_repeat")
    after = stored_counts(settings.database_path)
    if (
        repeat["new_messages"] or repeat["processed_messages"] or repeat["summary_updates"]
        or repeat["pending_messages"] or before != after or after[1]
    ):
        raise DemoError("repeat_run_changed_database_or_found_duplicates")
    event("check_duplicates", message_rows=after[0], duplicate_keys=after[1], summary_rows=after[2])

    sent = await call(session, "send_message", chat_id=args.group, text=DEMO_TEXT, confirm=True)
    event("confirmed_send", chat_type="group", confirmed=sent["message_id"] > 0)
    page = await call(session, "get_messages", chat_id=args.group, limit=10)
    if not any(message["id"] == sent["message_id"] for message in page["messages"]):
        raise DemoError("sent_message_not_visible")
    incremental = await sync(session, "incremental_sync")
    after_send = stored_counts(settings.database_path)
    if after_send[0] != after[0] + 1 or after_send[1] != 0 or incremental["pending_messages"]:
        raise DemoError("incremental_database_check_failed")

    async with asyncio.timeout(settings.interval + 120):
        while True:
            status = await call(session, "get_sync_status")
            last = status["last_result"]
            if last and last["source"] == "scheduled" and last["started_at"] >= incremental["finished_at"]:
                if last["status"] != "ok" or last["new_messages"] or last["pending_messages"]:
                    raise DemoError("scheduled_sync_not_clean")
                event("scheduled_sync", started_at=last["started_at"], finished_at=last["finished_at"],
                      new_messages=last["new_messages"], pending_messages=last["pending_messages"])
                return
            await asyncio.sleep(1)


async def main_loop(settings: Settings, args):
    env = {key: os.environ[key] for key in ENV_KEYS if key in os.environ}
    if args.discover:
        env.update(SYNC_CHAT_IDS="", ENABLE_SEND="false")
    server = StdioServerParameters(
        command=sys.executable, args=["-m", "telegram_mcp", "serve"], env=env,
        cwd=Path.cwd(),
    )
    async with asyncio.timeout(1800), stdio_client(server) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = {tool.name for tool in (await session.list_tools()).tools}
            if not TOOLS <= tools:
                raise DemoError("mcp_tool_discovery_incomplete")
            if args.discover:
                async for chat in dialogs(session):
                    print(json.dumps(chat, ensure_ascii=True))
                return
            event("mcp_discovery", tools=sorted(TOOLS))
            await verify(session, settings, args)
            event("demo_complete")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discover", action="store_true", help="Print local chat IDs and titles only")
    parser.add_argument("--group", type=int)
    parser.add_argument("--dm", type=int)
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--confirm-send", action="store_true", help=f"Send to the test group: {DEMO_TEXT}")
    args = parser.parse_args()
    quiet_dependencies()

    try:
        settings = Settings.load()
        if not args.discover:
            if (
                not args.confirm_send or not settings.enable_send or not args.group or not args.dm
                or args.group >= 0 or args.dm <= 0
                or set(settings.chat_ids) != {args.group, args.dm}
            ):
                parser.error("Demo requires --group, --dm and --confirm-send with exactly two approved IDs and ENABLE_SEND=true")
            if not (settings.openrouter_key and settings.openrouter_model):
                parser.error("Set OPENROUTER_API_KEY and OPENROUTER_MODEL locally")
            args.date = (args.date or datetime.now(settings.timezone).date()).isoformat()
        asyncio.run(main_loop(settings, args))
    except Exception as exc:
        while isinstance(exc, ExceptionGroup) and len(exc.exceptions) == 1:
            exc = exc.exceptions[0]
        code = str(exc) if isinstance(exc, (DemoError, ConnectorError)) else "demo_connection_or_runtime_failed"
        event("failed", code=code)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
