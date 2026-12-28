"""A large derivation is parsed once per build: its add, its build and the resolved one's add. nixidae/nixidae#2319."""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.derivation_env import INLINE_CHARS
from pynixd.goals.resolution import unparse_basic_derivation
from pynixd_store import drv_parser
from pynixd_store.drv_parser import (
    Derivation,
    DerivationFormatError,
    from_basic_derivation,
    keep_parsed,
    outline,
    parse_drv,
    parse_store_drv,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.anyio

OUT = "/nix/store/00000000000000000000000000000000-big"
PATH = "/nix/store/11111111111111111111111111111111-big.drv"


def _text(size: int = INLINE_CHARS, last: str = "") -> bytes:
    env = f'("a","1"),("out","{OUT}"),("v","{"x" * size}{last}")'
    src = "/nix/store/22222222222222222222222222222222-src"
    return f'Derive([("out","{OUT}","","")],[],["{src}"],"x86_64-linux","/bin/sh",["-c"],[{env}])'.encode()


@pytest.fixture(autouse=True)
def parses(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[int]]:
    """The size of each text parsed, with nothing kept from another test."""
    sizes: list[int] = []

    def recording(content: str | bytes, name: str | None = None) -> Derivation:
        sizes.append(len(content))
        return parse_drv(content, name)

    monkeypatch.setattr(drv_parser, "parse_drv", recording)
    drv_parser.PARSED.configure(max_bytes=0, idle_seconds=60)
    drv_parser.PARSED.configure(max_bytes=1 << 28, idle_seconds=60)
    yield sizes
    drv_parser.PARSED.configure(max_bytes=0, idle_seconds=60)
    drv_parser.PARSED.configure(max_bytes=1 << 28, idle_seconds=60)


async def test_the_same_bytes_are_parsed_once(parses: list[int]) -> None:
    raw = _text()
    async with anyio.create_task_group() as tg:
        for _ in range(3):
            tg.start_soon(parse_store_drv, PATH, raw, "/nix/store")
    again = await parse_store_drv(PATH, bytes(bytearray(raw)), "/nix/store")

    assert len(parses) == 1
    assert again == parse_drv(raw)


async def test_other_bytes_at_the_same_path_are_parsed(parses: list[int]) -> None:
    """A trusted client can put another text at a path."""
    await parse_store_drv(PATH, _text(), "/nix/store")
    other = await parse_store_drv(PATH, _text(last="y"), "/nix/store")

    assert len(parses) == 2
    assert other.env["v"].endswith("y")


async def test_a_caller_that_changes_its_derivation_changes_no_other() -> None:
    raw = _text()
    first = await parse_store_drv(PATH, raw, "/nix/store")
    first.env["a"] = "2"
    first.outputs.clear()
    first.input_srcs.clear()
    first.args.append("more")

    assert await parse_store_drv(PATH, raw, "/nix/store") == parse_drv(raw)


async def test_the_name_is_checked_for_kept_bytes_too() -> None:
    raw = _text()
    await parse_store_drv(PATH, raw, "/nix/store")
    with pytest.raises(DerivationFormatError, match="is not a valid derivation path"):
        await parse_store_drv(PATH.removesuffix(".drv"), raw, "/nix/store")


async def test_a_small_one_is_not_kept(parses: list[int]) -> None:
    raw = _text(size=10)
    for _ in range(2):
        await parse_store_drv(PATH, raw, "/nix/store")

    assert len(parses) == 2
    assert drv_parser.PARSED.stats.entries == 0


async def test_what_a_goal_printed_answers_as_its_parse_does(parses: list[int]) -> None:
    """The resolved derivation: the goal has it, and the registration reads the text back."""
    basic = outline(parse_drv(_text()))
    raw = unparse_basic_derivation(basic)
    await keep_parsed("big.drv", raw, from_basic_derivation(basic))
    kept = await parse_store_drv(PATH, raw, "/nix/store")

    assert parses == []
    parsed = parse_drv(raw)
    assert kept == parsed
    assert list(kept.env) == list(parsed.env)


async def test_the_memory_is_bounded(parses: list[int]) -> None:
    drv_parser.PARSED.configure(max_bytes=INLINE_CHARS + 10_000, idle_seconds=60)
    for last in "ab":
        await parse_store_drv(PATH, _text(last=last), "/nix/store")

    assert drv_parser.PARSED.stats.entries == 1
    assert drv_parser.PARSED.stats.bytes <= INLINE_CHARS + 10_000
    assert len(parses) == 2
