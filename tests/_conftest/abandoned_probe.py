"""Record work dropped where nobody sees it: what the loop's exception handler logs, and what pytest
records as an unawaited coroutine or an exception ignored at collection.

The loop's handler runs for what no caller can receive: a pending task destroyed at collection ("Task
was destroyed but it is pending!"), an exception nobody read. anyio's test runner sets its own handler
on its loop: it fails the test for a context that holds an `Exception`, and passes every other context
to the default handler. asyncio's and uvloop's default handler logs on the `asyncio` logger at ERROR. A
stdlib record never passes the structlog chain, so it is not in a test's events; `install` puts a
handler on that logger.

"coroutine ... was never awaited" is a `RuntimeWarning`, and an exception raised in `__del__` is a
`PytestUnraisableExceptionWarning`. pytest records both per test phase, so `pytest_warning_recorded`
takes them. A warning from the call phase reaches the buffer before `test_logging` drains it; one from
the teardown phase reaches the next test's drain, and its `nodeid` names the test that caused it.

Each fires when the object is collected, which can be after the test that dropped it: the event lands
on a later test instead of nowhere.
"""

from __future__ import annotations

import logging
import warnings
from typing import Any, Final

import pytest

ABANDONED: Final = "test_work_abandoned"

_seen: list[dict[str, Any]] = []


def _first_line(text: str) -> str:
    return text.split("\n", 1)[0]


class _LoopErrors(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        _seen.append({"event": ABANDONED, "kind": _first_line(message), "detail": message})


class _Warnings:
    @pytest.hookimpl
    def pytest_warning_recorded(self, warning_message: warnings.WarningMessage, nodeid: str) -> None:
        text = str(warning_message.message)
        unawaited = issubclass(warning_message.category, RuntimeWarning) and "was never awaited" in text
        if unawaited or issubclass(warning_message.category, pytest.PytestUnraisableExceptionWarning):
            _seen.append(
                {
                    "event": ABANDONED,
                    "kind": warning_message.category.__name__,
                    "detail": f"{nodeid}: {_first_line(text)}",
                }
            )


HANDLER: Final = _LoopErrors(logging.ERROR)
PLUGIN: Final = _Warnings()


def install(config: pytest.Config) -> None:
    logging.getLogger("asyncio").addHandler(HANDLER)
    config.pluginmanager.register(PLUGIN, "pynixd-abandoned-probe")


def begin() -> None:
    """Nothing: an event recorded between two tests belongs to the next one."""


def end(_begun: None) -> list[dict[str, Any]]:
    return drain()


def drain() -> list[dict[str, Any]]:
    """What was recorded since the last drain, as events."""
    out = list(_seen)
    del _seen[: len(out)]
    return out
