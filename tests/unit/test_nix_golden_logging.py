"""Builder log lines against `src/libutil-tests/logging.cc` (nixidae/nixidae#1693).

`handleJSONLogMessage` is `jsonlog.handle`. The golden `.log` files are the output of the pinned master's handler
with `trusted = true`. pynixd handles a builder's lines, which Nix reads with `trusted = false`, and it follows the
handler of the guest's Nix (`nixVersions.latest`, 2.35): master checks the type of each field and words its
warnings anew. So the port checks only what both handlers agree on: which lines a handler consumes, and which it
refuses. `test_build_json_log.py` holds the 2.35 messages.
"""

from __future__ import annotations

import pytest

from nix_daemon_protocol.protocol import Verbosity
from pynixd_store.builder.jsonlog import Message, handle
from tests._conftest.nix_golden import unaccounted, unit_test_data

SOURCE = "libutil-tests/logging.cc"

PORTED = {"JSONLogMessageCharacterisationTest.writesExpectedLogs"}

RENDERED = (
    "the client renders an error: pynixd sends its parts on the wire (`LogError`) and renders no `ErrorInfo` itself"
)
FORMAT = "pynixd builds messages with f-strings and `hintfmt.magenta`; it has no format engine to check"

NOT_PORTED: dict[str, str] = {
    **{
        f"logEI.{name}": RENDERED
        for name in (
            "capturesBasicProperties",
            "jsonOutput",
            "appendingHintsToPreviousError",
            "picksUpSystemErrorExitCode",
            "loggingErrorOnInfoLevel",
            "loggingErrorOnTalkativeLevel",
            "loggingErrorOnChattyLevel",
            "loggingErrorOnDebugLevel",
            "loggingErrorOnVomitLevel",
        )
    },
    **{
        f"logError.{name}": RENDERED
        for name in (
            "logErrorWithoutHintOrCode",
            "logErrorWithPreviousAndNextLinesOfCode",
            "logErrorWithInvalidFile",
            "logErrorWithOnlyHintAndName",
        )
    },
    "logWarning.logWarningWithNameDescriptionAndHint": RENDERED,
    "logWarning.logWarningWithFileLineNumAndCode": RENDERED,
    "addTrace.showTracesWithShowTrace": RENDERED,
    "addTrace.hideTracesWithoutShowTrace": RENDERED,
    "errpos.invalidPos": RENDERED,
    "HintFmt.percentStringWithoutArgs": FORMAT,
    "HintFmt.fmtToHintfmt": FORMAT,
    "HintFmt.tooFewArguments": FORMAT,
    "HintFmt.tooManyArguments": FORMAT,
}

MASTER_OUTPUT = "the output of the pinned master's handler with `trusted = true`; see the module docstring"

DATA: dict[str, str | None] = {
    "logging/handle-json-message/legitimate": None,
    "logging/handle-json-message/garbage-in": None,
    "logging/handle-json-message/legitimate.log": MASTER_OUTPUT,
    "logging/handle-json-message/garbage-in.log": MASTER_OUTPUT,
}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def sections(stem: str) -> dict[str, list[str]]:
    """The `@nix` lines of a golden input, under the `#` comment above them."""
    found: dict[str, list[str]] = {}
    title = ""
    for line in (unit_test_data(SOURCE) / "logging" / "handle-json-message" / stem).read_text().splitlines():
        if line.startswith("# "):
            title = line.removeprefix("# ")
        elif line.startswith("@nix "):
            found.setdefault(title, []).append(line)
    return found


def legitimate() -> list[str]:
    return [line for lines in sections("legitimate").values() for line in lines]


@pytest.mark.parametrize("line", legitimate(), ids=lambda _: "line")
def test_a_legitimate_line_is_consumed(line: str) -> None:
    events, consumed = handle(line)
    assert consumed
    assert not [e for e in events if isinstance(e, Message)]


def refused_by_both() -> list[str]:
    """`Obvious garbage first` and `Not a string action`: 2.35 and master refuse each line."""
    found = sections("garbage-in")
    return [*found["Obvious garbage first"], *found["Not a string action"]]


@pytest.mark.parametrize("line", refused_by_both(), ids=lambda _: "line")
def test_a_garbage_line_is_refused(line: str) -> None:
    events, consumed = handle(line)
    assert not consumed
    [event] = events
    assert isinstance(event, Message)
    assert event.level in (Verbosity.ERROR, Verbosity.WARN)
