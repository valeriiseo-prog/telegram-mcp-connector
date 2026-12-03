import asyncio
import os
import subprocess
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from scripts.demo import verify
from fakes import DM, GROUP, settings_for


@asynccontextmanager
async def mcp_session(tmp_path, enable_send):
    fixture = Path(__file__).with_name("stdio_fixture.py")
    server = StdioServerParameters(
        command=sys.executable,
        args=[str(fixture)],
        env={
            "MCP_FIXTURE_PATH": str(tmp_path), "MCP_FIXTURE_SEND": str(enable_send).lower(),
            "PYTHONPATH": os.environ.get("PYTHONPATH", ""),
        },
    )
    log = tmp_path / "stderr.log"
    with log.open("w+", encoding="utf-8") as stderr:
        async with stdio_client(server, errlog=stderr) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                yield session
        stderr.seek(0)
        diagnostics = stderr.read()
    assert "<private fixture text>" not in diagnostics
    assert "fake-external-message" not in diagnostics


async def result(session, tool, **args):
    call = await session.call_tool(tool, args)
    assert not call.isError, call.content
    return call.structuredContent


async def error(session, tool, expected, **args):
    call = await session.call_tool(tool, args)
    assert call.isError
    assert expected in str(call.content)


def test_stdio_discovery_real_tool_calls_and_scheduling(tmp_path):
    async def scenario():
        async with mcp_session(tmp_path, True) as session:
            tools = {tool.name: tool for tool in (await session.list_tools()).tools}
            assert set(tools) == {
                "list_chats", "get_messages", "send_message", "sync_now",
                "get_sync_status", "get_daily_summary",
            }
            assert "ctx" not in tools["get_messages"].inputSchema["properties"]
            first = await result(session, "list_chats", limit=1)
            assert first["chats"][0]["type"] == "group"
            second = await result(session, "list_chats", limit=1, cursor=first["next_cursor"])
            assert second["chats"][0]["type"] == "dm"
            await error(session, "list_chats", "validation", limit=101)

            page = await result(session, "get_messages", chat_id=GROUP, limit=1)
            assert page["messages"][0]["id"] == 9 and page["next_before_id"] == 9
            previous = await result(session, "get_messages", chat_id=GROUP, before_id=9)
            assert [item["id"] for item in previous["messages"]] == [5]
            await error(session, "get_messages", "chat_not_allowlisted", chat_id=99)
            await error(session, "send_message", "send_confirmation_required", chat_id=GROUP, text="fake-external-message")
            await error(session, "send_message", "chat_not_allowlisted", chat_id=99, text="fake-external-message", confirm=True)
            await error(session, "send_message", "validation", chat_id=GROUP, text="fake-external-message", confirm="true")
            await error(session, "send_message", "validation", chat_id=GROUP, text="x" * 4097, confirm=True)
            await error(session, "send_message", "send_text_empty", chat_id=GROUP, text=" ", confirm=True)
            sent = await result(session, "send_message", chat_id=GROUP, text="fake-external-message", confirm=True)
            assert sent["message_id"] == 10

            sync = await result(session, "sync_now")
            assert sync["status"] == "ok"
            assert sync["new_messages"] in (0, 4)
            rerun = await result(session, "sync_now")
            assert rerun["new_messages"] == 0 and rerun["summary_updates"] == 0
            found = await result(session, "get_daily_summary", chat_id=DM, date=NOW_DATE)
            assert found["status"] == "found" and found["revision"] == 1
            absent = await result(session, "get_daily_summary", chat_id=DM, date="2026-12-01")
            assert absent["status"] == "not_found"
            await error(session, "get_daily_summary", "invalid_date", chat_id=DM, date="2026-02-31")
            async with asyncio.timeout(5):
                while True:
                    status = await result(session, "get_sync_status")
                    if status["last_result"]["source"] == "scheduled":
                        assert status["last_success"]
                        assert status["pending_messages"] == 0
                        break
                    await asyncio.sleep(0.1)

    asyncio.run(scenario())


NOW_DATE = "2026-12-03"


def test_demo_checks_counts_and_sanitizes_its_log(tmp_path, capsys):
    async def scenario():
        async with mcp_session(tmp_path, True) as session:
            config = settings_for(tmp_path, interval=1)
            await verify(session, config, SimpleNamespace(group=GROUP, dm=DM, date=NOW_DATE))

    asyncio.run(scenario())
    output = capsys.readouterr().out
    assert '"step": "scheduled_sync"' in output
    assert '"duplicate_keys": 0' in output
    assert "<private fixture text>" not in output
    assert str(GROUP) not in output


def test_disabled_send_and_config_error_go_to_stderr(tmp_path):
    async def scenario():
        async with mcp_session(tmp_path, False) as session:
            await error(session, "send_message", "send_disabled", chat_id=GROUP, text="fake-external-message", confirm=True)

    asyncio.run(scenario())
    process = subprocess.run(
        [sys.executable, "-m", "telegram_mcp", "serve"],
        env={**os.environ, "TELEGRAM_MCP_ENV": str(tmp_path / "absent.env")},
        capture_output=True, text=True, timeout=15,
    )
    assert process.returncode == 1
    assert not process.stdout
    assert process.stderr.strip() == "telegram-mcp: env_file_missing"
