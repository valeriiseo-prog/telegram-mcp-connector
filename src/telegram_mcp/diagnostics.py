import logging
import sys


def quiet_dependencies():
    # SDK validation/network errors may include sensitive inputs.
    logging.disable(logging.CRITICAL)


def report(code: str):
    print(f"telegram-mcp: {code}", file=sys.stderr, flush=True)
