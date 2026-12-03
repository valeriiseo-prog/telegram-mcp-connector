import asyncio
from contextlib import closing
from datetime import timedelta

import pytest

from telegram_mcp.config import ConnectorError, lock_paths
from telegram_mcp.storage import Storage
from telegram_mcp.sync import Sync
from fakes import DM, GROUP, NOW, FakeLLM, FakeTelegram, message, settings_for


def run(sync):
    return asyncio.run(sync.run())


def rows(storage, chat):
    return [row[0] for row in storage.db.execute(
        "SELECT message_id FROM messages WHERE chat_id = ? ORDER BY message_id", (chat,),
    )]


def test_multi_page_initial_and_missed_runs(tmp_path):
    settings = settings_for(tmp_path)
    telegram = FakeTelegram({
        GROUP: [message(1, "Old", NOW - timedelta(days=2)),
                message(7), message(18), message(28), message(50), message(72)],
        DM: [message(31), message(35), message(90)],
    })
    llm = FakeLLM()
    with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
        sync = Sync(settings, storage, telegram, llm, page_size=2, clock=lambda: NOW)
        changes = run(sync)
        assert (changes["chats_scanned"], changes["new_messages"], changes["summary_updates"]) == (2, 8, 2)
        assert run(sync)["new_messages"] == 0
        assert len(telegram.scans) == 2
        assert len(llm.calls) == 2
        telegram.chats[GROUP].extend((message(109), message(801, "Ship")))
        telegram.chats[DM].append(message(851, "Ship"))
        changes = run(sync)
        assert (changes["new_messages"], changes["processed_messages"]) == (3, 3)
        assert [item.id for item in llm.calls[-2][3]] == [109, 801]
        assert llm.calls[-2][4] is not None
        assert rows(storage, GROUP) == [7, 18, 28, 50, 72, 109, 801]
        assert rows(storage, DM) == [31, 35, 90, 851]
        assert storage.status(settings.chat_ids)["last_success"] == NOW.isoformat()
        assert storage.db.execute("SELECT count(*) FROM daily_summaries").fetchone()[0] == 2


def test_resume_after_page_error_keeps_initial_cutoff_and_upper(tmp_path):
    settings = settings_for(tmp_path)
    telegram = FakeTelegram({
        GROUP: [message(i, "Approved", NOW - timedelta(hours=23)) for i in (4, 6, 9, 33)],
        DM: [message(20)],
    })
    llm = FakeLLM()
    telegram.failed_after[GROUP] = 2
    with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
        sync = Sync(settings, storage, telegram, llm, page_size=2, clock=lambda: NOW)
        first = run(sync)
        assert first["status"] == "partial"
        assert first["new_messages"] == 3
        assert rows(storage, GROUP) == [4, 6]
        assert rows(storage, DM) == [20]
        assert sync.status()["last_success"] is None

    telegram.failed_after.clear()
    # Arrives after the first boundary and uses a timestamp earlier than the initial cutoff.
    telegram.chats[GROUP].append(message(72, "Late", NOW - timedelta(days=2)))
    with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
        sync = Sync(settings, storage, telegram, llm, page_size=2, clock=lambda: NOW + timedelta(days=3))
        assert run(sync)["new_messages"] == 2
        assert telegram.scans[-1] == (GROUP, 6, 33)
        assert run(sync)["new_messages"] == 1
        assert telegram.scans[-1] == (GROUP, 33, 72)
        assert run(sync)["new_messages"] == 0
        assert rows(storage, GROUP) == [4, 6, 9, 33, 72]


def test_transaction_rolls_back_rows_and_checkpoint(tmp_path):
    settings = settings_for(tmp_path, chat_ids=(GROUP,))
    telegram = FakeTelegram({GROUP: [message(13), message(14), message(92)]})
    with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
        storage.db.execute("""CREATE TRIGGER abort_checkpoint BEFORE UPDATE OF checkpoint ON sync_state
                              BEGIN SELECT RAISE(ABORT, 'sensitive message'); END""")
        sync = Sync(settings, storage, telegram, FakeLLM(), page_size=2, clock=lambda: NOW)
        assert run(sync)["errors"] == [{"stage": "fetch", "chat_id": GROUP, "code": "storage_error"}]
        assert rows(storage, GROUP) == []
        assert storage.checkpoint(GROUP, NOW).message_id == 0
        storage.db.execute("DROP TRIGGER abort_checkpoint")
        assert run(sync)["new_messages"] == 3
        assert rows(storage, GROUP) == [13, 14, 92]


def test_concurrent_manual_and_scheduled_sync(tmp_path):
    settings = settings_for(tmp_path, chat_ids=(GROUP,))

    async def scenario():
        telegram = FakeTelegram({GROUP: [message(1)]})
        telegram.entered = asyncio.Event()
        telegram.release = asyncio.Event()
        with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
            sync = Sync(settings, storage, telegram, FakeLLM(), clock=lambda: NOW)
            scheduled = asyncio.create_task(sync.run("scheduled"))
            await telegram.entered.wait()
            assert sync.status()["running"]
            assert await sync.run() == {"status": "already_running"}
            telegram.release.set()
            assert (await scheduled)["new_messages"] == 1
            assert sync.status()["last_result"]["source"] == "scheduled"
            assert rows(storage, GROUP) == [1]

    asyncio.run(scenario())


def test_account_and_instance_lock(tmp_path):
    settings = settings_for(tmp_path)
    with lock_paths(settings.session_path, settings.database_path):
        for path in (settings.session_path, settings.database_path):
            with pytest.raises(ConnectorError, match="instance_already_running"), lock_paths(path):
                pytest.fail("A second lock succeeded")
        with closing(Storage(settings.database_path, 1, settings.timezone)):
            with pytest.raises(ConnectorError, match="database_account_mismatch"):
                Storage(settings.database_path, 2, settings.timezone)
    with lock_paths(settings.session_path, settings.database_path):
        pass


def test_flood_wait_does_not_block_other_chat_or_move_checkpoint(tmp_path):
    settings = settings_for(tmp_path)
    telegram = FakeTelegram({GROUP: [message(1)], DM: [message(2)]})
    telegram.flood_chats.add(GROUP)
    with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
        sync = Sync(settings, storage, telegram, FakeLLM(), clock=lambda: NOW)
        first = run(sync)
        assert first["errors"][0]["retry_after_seconds"] == 60
        assert rows(storage, GROUP) == []
        assert rows(storage, DM) == [2]
        telegram.flood_chats.clear()
        assert run(sync)["status"] == "partial"
        sync.flood_until[GROUP] = 0
        assert run(sync)["new_messages"] == 1


def test_arrivals_during_scan_wait_for_next_boundary(tmp_path):
    settings = settings_for(tmp_path, chat_ids=(GROUP,))

    async def scenario():
        telegram = FakeTelegram({GROUP: [message(1), message(3)]})
        telegram.entered = asyncio.Event()
        telegram.release = asyncio.Event()
        with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
            sync = Sync(settings, storage, telegram, FakeLLM(), clock=lambda: NOW)
            task = asyncio.create_task(sync.run())
            await telegram.entered.wait()
            telegram.chats[GROUP].append(message(98))
            telegram.release.set()
            assert (await task)["new_messages"] == 2
            assert (await sync.run())["new_messages"] == 1
            assert rows(storage, GROUP) == [1, 3, 98]

    asyncio.run(scenario())


def test_empty_initial_history_is_scanned_again(tmp_path):
    settings = settings_for(tmp_path, chat_ids=(GROUP,))
    telegram = FakeTelegram()
    with closing(Storage(settings.database_path, 1, settings.timezone)) as storage:
        sync = Sync(settings, storage, telegram, FakeLLM(), clock=lambda: NOW)
        assert run(sync)["new_messages"] == 0
        telegram.chats[GROUP] = [message(590)]
        assert run(sync)["new_messages"] == 1
