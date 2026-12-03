"""Run the production MCP tools against deterministic adapters in a subprocess."""
import os
from contextlib import asynccontextmanager, closing
from pathlib import Path

from telegram_mcp.diagnostics import quiet_dependencies
from telegram_mcp.server import App, create_server
from telegram_mcp.storage import Storage
from telegram_mcp.sync import Sync
from fakes import DM, GROUP, NOW, FakeLLM, FakeTelegram, message, settings_for


@asynccontextmanager
async def fake_app(settings):
    telegram = FakeTelegram({
        GROUP: [message(5, "<private fixture text>"), message(9, "Approved")],
        DM: [message(12, "Ship")],
    })
    with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
        sync = Sync(settings, storage, telegram, FakeLLM(), clock=lambda: NOW)
        yield App(settings, telegram, storage, sync)


if __name__ == "__main__":
    quiet_dependencies()
    config = settings_for(
        Path(os.environ["MCP_FIXTURE_PATH"]), interval=1,
        enable_send=os.environ["MCP_FIXTURE_SEND"] == "true",
    )
    create_server(config, fake_app).run()
