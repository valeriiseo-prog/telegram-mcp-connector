import asyncio
from types import SimpleNamespace

import pytest
from telethon import TelegramClient, errors, types

from telegram_mcp import auth
from telegram_mcp.config import ConnectorError
from telegram_mcp.telegram import Telegram
from fakes import GROUP, NOW, settings_for


class HistoryWire:
    peer = types.InputPeerChannel(1234567890, 888)
    ids = list(range(4, 800, 3))
    iter_messages = TelegramClient.iter_messages

    @staticmethod
    def is_connected():
        return True

    async def get_input_entity(self, entity):
        return self.peer

    async def __call__(self, request):
        assert request.min_id == request.max_id == 0
        assert request.peer == self.peer
        if request.add_offset < 0:
            assert request.add_offset == -request.limit
            window = [i for i in self.ids if i >= request.offset_id][:request.limit]
        else:
            window = [i for i in self.ids if not request.offset_id or i < request.offset_id]
            window = window[-request.limit:]
        return types.messages.MessagesSlice(
            count=len(self.ids),
            messages=[
                SimpleNamespace(
                    id=i, raw_text="Ok", action=None, media=None, date=NOW, sender_id=123,
                    _finish_init=lambda *args: None,
                )
                for i in reversed(window)
            ],
            chats=[], users=[], topics=[],
        )


def test_telethon_iterator_exclusive_boundaries_and_protocol_pages(monkeypatch):
    # Run the installed iterator against a deterministic GetHistory wire response.
    def without_delay(*args, **kwargs):
        kwargs["wait_time"] = 0
        return HistoryWire.iter_messages(*args, **kwargs)

    wire = HistoryWire()
    monkeypatch.setattr(wire, "iter_messages", lambda *args, **kwargs: without_delay(wire, *args, **kwargs))
    telegram = Telegram(wire)
    telegram.peers[GROUP] = wire.peer

    async def scenario():
        recent = await telegram.recent(GROUP, 3, 20)
        assert [item.id for item in recent] == [19, 16, 13]
        fetched = [item.id async for item in telegram.history(GROUP, 10, 490)]
        assert fetched == [i for i in wire.ids if 10 < i <= 490]
        assert len(fetched) > 100
        final = [item.id async for item in telegram.history(GROUP, 490, 799)]
        assert final == [i for i in wire.ids if 490 < i <= 799]

    asyncio.run(scenario())


def test_uncertain_send_is_not_retried_or_echoed():
    class Wire(HistoryWire):
        attempts = 0

        async def send_message(self, peer, text, **kwargs):
            self.attempts += 1
            assert kwargs == {"parse_mode": None, "link_preview": False}
            raise TimeoutError(f"sensitive message {text}")

    wire = Wire()
    telegram = Telegram(wire)
    telegram.peers[GROUP] = wire.peer
    with pytest.raises(ConnectorError, match="^send_outcome_unknown_check_chat_before_retry$"):
        asyncio.run(telegram.send(GROUP, "Private"))
    assert wire.attempts == 1


def test_login_code_and_2fa_stay_out_of_output(tmp_path, monkeypatch, capsys):
    class LoginWire:
        disconnected = False

        async def connect(self):
            pass

        async def get_me(self):
            return None

        async def send_code_request(self, phone):
            assert phone == "demonstration-phone-placeholder"
            return SimpleNamespace(phone_code_hash="fake-cookie")

        async def sign_in(self, phone=None, code=None, **kwargs):
            if phone is not None:
                assert code == "fake-code" and kwargs["phone_code_hash"] == "fake-cookie"
                raise errors.SessionPasswordNeededError(None)
            assert kwargs["password"] == "fake-2fa"
            return SimpleNamespace(bot=False)

        async def disconnect(self):
            self.disconnected = True

    wire = LoginWire()
    entries = iter(["demonstration-phone-placeholder", "fake-code"])

    async def password(*, rejected):
        assert not rejected
        return "fake-2fa"

    monkeypatch.setattr(auth.sys.stdin, "isatty", lambda: True)
    def client(settings, *, receive_updates):
        assert not receive_updates
        return wire

    monkeypatch.setattr(auth, "telegram_client", client)
    monkeypatch.setattr(auth, "prompt_2fa_password", password)
    monkeypatch.setattr(auth.getpass, "getpass", lambda prompt: next(entries))
    asyncio.run(auth.login(settings_for(tmp_path)))
    assert wire.disconnected
    out, err = capsys.readouterr()
    assert out == "Telegram user session is ready.\n"
    assert not err


def test_qr_login_refreshes_expired_code_and_handles_2fa(tmp_path, monkeypatch, capsys):
    displayed = []

    class LoginQr:
        url = "tg://login?token=first-fake"
        waiting = False

        async def wait(self):
            self.waiting = True
            await asyncio.sleep(0)
            if self.url.endswith("first-fake"):
                raise TimeoutError
            raise errors.SessionPasswordNeededError(None)

        async def recreate(self):
            self.waiting = False
            self.url = "tg://login?token=second-fake"

    class LoginWire:
        async def connect(self):
            pass

        async def get_me(self):
            return None

        async def qr_login(self):
            return login_qr

        async def sign_in(self, *, password):
            assert password == "fake-2fa"
            return SimpleNamespace(bot=False)

        async def disconnect(self):
            pass

    def factory(settings, *, receive_updates):
        assert receive_updates is True
        return LoginWire()

    def display(url):
        assert login_qr.waiting
        displayed.append(url)

    async def password(*, rejected):
        assert not rejected
        return "fake-2fa"

    login_qr = LoginQr()
    monkeypatch.setattr(auth.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr(auth.sys.stdout, "isatty", lambda: True)
    monkeypatch.setattr(auth, "telegram_client", factory)
    monkeypatch.setattr(auth, "display_qr", display)
    monkeypatch.setattr(auth, "prompt_2fa_password", password)
    asyncio.run(auth.login(settings_for(tmp_path), qr=True))
    assert displayed == ["tg://login?token=first-fake", "tg://login?token=second-fake"]
    output = capsys.readouterr()
    assert "QR code expired" in output.out and "Telegram user session is ready." in output.out
    assert "fake" not in output.out + output.err


def test_rejected_password_can_be_reentered_without_another_qr(monkeypatch, capsys):
    attempts = []
    entered = iter(["test-fail", " Привіт 🙂 "])

    class LoginWire:
        async def sign_in(self, *, password):
            attempts.append(password)
            if len(attempts) == 1:
                raise errors.PasswordHashInvalidError(None)
            return "authorized"

    async def password(*, rejected):
        assert rejected is bool(attempts)
        return next(entered)

    monkeypatch.setattr(auth, "prompt_2fa_password", password)
    assert asyncio.run(auth.login_with_password(LoginWire())) == "authorized"
    assert attempts == ["test-fail", " Привіт 🙂 "]
    output = capsys.readouterr()
    assert not output.out and not output.err


def test_qr_renderer_never_prints_token_as_text(monkeypatch, capsys):
    monkeypatch.setattr(auth.sys.stdout, "isatty", lambda: True)
    auth.display_qr("tg://login?token=local-test-token")
    output = capsys.readouterr()
    assert "Link Desktop Device" in output.out
    assert "█" in output.out
    assert "local-test-token" not in output.out + output.err
