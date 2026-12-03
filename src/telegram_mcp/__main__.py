import argparse
import asyncio
import os
import sqlite3

from .auth import login
from .config import ConnectorError, Settings
from .diagnostics import quiet_dependencies, report
from .server import create_server


def main() -> int:
    parser = argparse.ArgumentParser(description="Telegram MCP Connector")
    parser.add_argument("command", nargs="?", default="serve", choices=("serve", "login"))
    parser.add_argument("--qr", action="store_true", help="Use a QR code for Telegram login")
    args = parser.parse_args()
    if args.qr and args.command != "login":
        parser.error("--qr is available only with login")
    quiet_dependencies()
    os.umask(0o077)
    try:
        settings = Settings.load()
        if args.command == "login":
            asyncio.run(login(settings, qr=args.qr))
        else:
            create_server(settings).run(transport="stdio")
    except KeyboardInterrupt:
        return 130
    except BaseExceptionGroup as group:
        # AnyIO can wrap lifespan startup failures in one or more task groups.
        exception = group
        while isinstance(exception, BaseExceptionGroup) and len(exception.exceptions) == 1:
            exception = exception.exceptions[0]
        report(startup_error(exception))
        return 1
    except Exception as exc:
        report(startup_error(exc))
        return 1
    return 0


def startup_error(exc: BaseException) -> str:
    if isinstance(exc, ConnectorError):
        return exc.code
    if isinstance(exc, TimeoutError):
        return "telegram_connection_timeout"
    if isinstance(exc, (OSError, sqlite3.Error)):
        return "local_runtime_unavailable"
    if isinstance(exc, EOFError):
        return "login_requires_interactive_terminal"
    return "connector_failed"


if __name__ == "__main__":
    raise SystemExit(main())
