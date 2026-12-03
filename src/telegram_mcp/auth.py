import asyncio
import getpass
import sys

import anyio
from qrcode import QRCode
from telethon import errors, types

from .config import ConnectorError, Settings, lock_paths
from .diagnostics import report
from .telegram import error_code, telegram_client


async def login(settings: Settings, *, qr: bool = False):
    if not sys.stdin.isatty():
        raise ConnectorError("login_requires_interactive_terminal")
    if qr and not sys.stdout.isatty():
        raise ConnectorError("qr_requires_interactive_output")
    with lock_paths(settings.session_path):
        client = telegram_client(settings, receive_updates=qr)
        try:
            async with asyncio.timeout(30):
                await client.connect()
                account = await client.get_me()
            if account is None:
                try:
                    account = await (login_by_qr(client) if qr else login_by_phone(client))
                except errors.SessionPasswordNeededError:
                    account = await login_with_password(client)
            if account is None or account.bot:
                raise ConnectorError("telegram_user_login_required")
            print("Telegram user session is ready.")
        except (errors.PhoneNumberInvalidError, errors.PhoneNumberBannedError) as exc:
            raise ConnectorError(
                "telegram_phone_invalid" if isinstance(exc, errors.PhoneNumberInvalidError)
                else "telegram_phone_banned",
            ) from None
        except (errors.PhoneNumberFloodError, errors.SendCodeUnavailableError, errors.AuthRestartError):
            raise ConnectorError("telegram_phone_code_delivery_unavailable") from None
        except (errors.ApiIdInvalidError, errors.ApiIdPublishedFloodError):
            raise ConnectorError("telegram_api_credentials_rejected") from None
        except (errors.PhoneCodeInvalidError, errors.PhoneCodeExpiredError):
            raise ConnectorError("telegram_login_code_invalid_or_expired") from None
        except errors.PasswordHashInvalidError:
            raise ConnectorError("telegram_2fa_password_invalid") from None
        except (errors.RPCError, OSError, ValueError) as exc:
            raise error_code(exc) from None
        finally:
            with anyio.CancelScope(shield=True):
                await client.disconnect()


async def login_by_phone(client):
    phone = getpass.getpass("Telegram phone (with country code): ").strip()
    if not phone:
        raise ConnectorError("telegram_phone_required")
    try:
        async with asyncio.timeout(30):
            sent = await client.send_code_request(phone)
    except TimeoutError:
        raise ConnectorError("telegram_code_request_timeout") from None
    if isinstance(getattr(sent, "type", None), types.auth.SentCodeTypeApp):
        print("Telegram sent the code to an already signed-in Telegram app.", flush=True)
    code = getpass.getpass("Telegram login code: ").strip()
    if not code:
        raise ConnectorError("telegram_code_required")
    async with asyncio.timeout(30):
        return await client.sign_in(phone, code, phone_code_hash=sent.phone_code_hash)


async def login_with_password(client):
    for attempt in range(3):
        password = await prompt_2fa_password(rejected=bool(attempt))
        if password is None:
            raise ConnectorError("telegram_2fa_cancelled")
        try:
            async with asyncio.timeout(30):
                return await client.sign_in(password=password)
        except errors.PasswordHashInvalidError:
            if attempt == 2:
                raise
        finally:
            del password


async def prompt_2fa_password(*, rejected: bool) -> str | None:
    if sys.platform != "win32":
        if rejected:
            print("Telegram rejected the password. Try again.", flush=True)
        return getpass.getpass("Telegram 2FA password: ") or None

    try:
        import tkinter as tk
        from tkinter import ttk
    except ImportError:
        raise ConnectorError("telegram_2fa_dialog_unavailable") from None

    try:
        window = tk.Tk()
    except tk.TclError:
        raise ConnectorError("telegram_2fa_dialog_unavailable") from None

    password = None
    finished = False

    def cancel(_event=None):
        nonlocal finished
        finished = True

    def submit(_event=None):
        nonlocal finished, password
        value = entry.get()
        if value:
            password = value
            finished = True
        else:
            message.set("Enter your Telegram 2FA password.")

    try:
        window.title("Telegram 2FA")
        window.resizable(False, False)
        body = ttk.Frame(window, padding=16)
        body.pack(fill="both", expand=True)
        message = tk.StringVar(value=(
            "Telegram rejected the password. Try again." if rejected
            else "Enter your Telegram 2FA password."
        ))
        ttk.Label(body, textvariable=message).pack(anchor="w")
        entry = ttk.Entry(body, show="*", width=40, exportselection=False)
        entry.pack(fill="x", pady=(8, 4))
        visible = tk.BooleanVar(value=False)
        ttk.Checkbutton(
            body, text="Show password", variable=visible,
            command=lambda: entry.configure(show="" if visible.get() else "*"),
        ).pack(anchor="w")
        buttons = ttk.Frame(body)
        buttons.pack(anchor="e", pady=(12, 0))
        ttk.Button(buttons, text="Cancel", command=cancel).pack(side="left", padx=(0, 8))
        ttk.Button(buttons, text="Sign in", command=submit).pack(side="left")
        window.protocol("WM_DELETE_WINDOW", cancel)
        window.bind("<Escape>", cancel)
        window.bind("<Return>", submit)
        window.attributes("-topmost", True)
        window.update_idletasks()
        entry.focus_force()
        while not finished:
            window.update()
            if not finished:
                # Keep Telethon's network loop responsive while the user types.
                await asyncio.sleep(0.05)
        entry.delete(0, "end")
        return password
    finally:
        window.destroy()


async def login_by_qr(client):
    async with asyncio.timeout(30):
        qr = await client.qr_login()
    for attempt in range(6):
        if attempt:
            print("QR code expired. Scan the new code below.", flush=True)
            async with asyncio.timeout(30):
                await qr.recreate()
        # Register the UpdateLoginToken handler before displaying a scannable code.
        waiter = asyncio.create_task(qr.wait())
        try:
            await asyncio.sleep(0)
            display_qr(qr.url)
            return await asyncio.wait_for(waiter, 60)
        except (TimeoutError, errors.AuthTokenExpiredError):
            continue
        finally:
            if not waiter.done():
                waiter.cancel()
                await asyncio.gather(waiter, return_exceptions=True)
    raise ConnectorError("telegram_qr_login_expired")


def display_qr(url: str):
    print("In Telegram on your phone, open Settings > Devices > Link Desktop Device.", flush=True)
    code = QRCode()
    code.add_data(url)
    code.print_ascii(tty=True)
    report("telegram_qr_ready")
