"""The rules of the host, ``rules.files``: read once, and opened once before they count. docs/design/rules.md.

The same function runs in ``pynixd check-settings``, in ``pynixd handover`` and at the start of the daemon, so a broken
file shows before it can stop the daemon.
"""

from __future__ import annotations

import contextlib
import threading
from typing import TYPE_CHECKING

import anyio
import anyio.from_thread
import anyio.lowlevel

from .exceptions import error_text
from .reach import RouteSource
from .routes import RULE_LIMIT, Rule
from .trusted_file import read_trusted

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from .routes import RulePlugin
    from .trusted_file import Owners

READ_LIMIT = 10.0
"""Seconds to read all files: one can be on a network mount that answers nothing."""


class HostRuleError(ValueError):
    """A file of ``rules.files`` that pynixd does not use; the text names it."""


async def read_host_rules(files: Sequence[Path], plugin: RulePlugin, owners: Owners | None) -> tuple[Rule, ...]:
    """The rules in *files*, in their order. Raises :exc:`HostRuleError` for the first that is no good.

    ``None`` for *owners* does not ask who can change a file: in the sandbox of a Nix build, the owners are others.
    """
    texts: list[str] = []
    fault: list[HostRuleError] = []
    done, token = anyio.Event(), anyio.lowlevel.current_token()

    def read() -> None:
        try:
            for file in files:
                texts.append(_text(file, owners))
        except HostRuleError as error:
            fault.append(error)
        with contextlib.suppress(RuntimeError):  # the loop has ended: nobody waits
            anyio.from_thread.run_sync(done.set, token=token)

    # Not anyio's worker thread: Python waits for that one at its end, so a dead mount would hold the process.
    threading.Thread(target=read, name="rules.files", daemon=True).start()
    with anyio.move_on_after(READ_LIMIT):
        await done.wait()
    if fault:
        raise fault[0]
    if not done.is_set():
        raise HostRuleError(f"rules.files: '{files[len(texts)]}' was not read within {READ_LIMIT:.0f} s")
    rules = tuple(Rule(str(file), text, RouteSource.HOST) for file, text in zip(files, texts, strict=True))
    for rule in rules:
        await _open_once(rule, plugin)
    return rules


def _text(file: Path, owners: Owners | None) -> str:
    try:
        return read_trusted(file, owners).decode()
    except (OSError, ValueError) as error:
        raise HostRuleError(f"rules.files: pynixd does not use '{file}': {error}") from error


async def _open_once(rule: Rule, plugin: RulePlugin) -> None:
    try:
        with anyio.fail_after(RULE_LIMIT):
            async with plugin.open(rule.text):
                pass
    except TimeoutError:
        raise HostRuleError(f"rules.files: '{rule.source}' did not open within {RULE_LIMIT:.0f} s") from None
    except Exception as error:
        raise HostRuleError(f"rules.files: '{rule.source}': {error_text(error)}") from error
