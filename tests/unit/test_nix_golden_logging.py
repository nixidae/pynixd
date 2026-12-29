"""Builder log lines against `src/libutil-tests/logging.cc` (nixidae/nixidae#1693).

`handleJSONLogMessage` is `jsonlog.handle`. The golden `.log` files are the output of Nix's handler with
`trusted = true`. pynixd handles a builder's lines, which Nix reads with `trusted = false`: it starts file transfers
alone. So the port compares the messages, and not the activities.
"""

from __future__ import annotations

import json

import pytest

from pynixd_store.builder.jsonlog import SOURCE as BUILDER, Message, handle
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
    "HintFmt.hintFmtArgument": FORMAT,
}

TRUSTED = "the activities of a trusted source, which pynixd's handler does not start; see the module docstring"

DATA: dict[str, str | None] = {
    "logging/handle-json-message/legitimate": None,
    "logging/handle-json-message/garbage-in": None,
    "logging/handle-json-message/legitimate.log": TRUSTED,
    "logging/handle-json-message/garbage-in.log": None,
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


def golden_messages() -> list[tuple[int, str]]:
    """The level and text of each message that Nix's handler logs for `garbage-in`."""
    log = (unit_test_data(SOURCE) / "logging" / "handle-json-message" / "garbage-in.log").read_text()
    events = [json.loads(line.removeprefix("@nix ")) for line in log.splitlines()]
    return [(e["level"], e["msg"]) for e in events if e["action"] == "msg"]


def test_a_garbage_line_gets_the_message_of_nix() -> None:
    """Nix's test names the line itself as the source of the message; pynixd's source is the builder."""
    found = []
    for lines in sections("garbage-in").values():
        for line in lines:
            events, consumed = handle(line)
            messages = [e for e in events if isinstance(e, Message)]
            assert consumed or messages, line
            found += [(m.level, m.text.replace(BUILDER, line)) for m in messages]

    def without_the_parse_error(messages: list[tuple[int, str]]) -> list[tuple[int, str]]:
        # The NIX-DEVIATION in `jsonlog.handle`: Python words a JSON syntax error in another way.
        return [(level, text.split("@nix ][: ")[0]) for level, text in messages]

    assert without_the_parse_error(found) == without_the_parse_error(golden_messages())
