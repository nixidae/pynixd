"""`warm_start` off: a build pod compiles no codec ahead of its first message (each pair cost 140-240 ms)."""

from __future__ import annotations

import pytest

from pynixd import wire
from pynixd.config import PynixdSettings

pytestmark = pytest.mark.anyio


@pytest.fixture
def compiled(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, frozenset[str]]]:
    calls: list[tuple[int, frozenset[str]]] = []
    monkeypatch.setattr(wire, "_WARM", set())
    monkeypatch.setattr(wire, "_COLD", False)
    monkeypatch.setattr(wire, "precompile", lambda version, features: calls.append((version, features)))
    return calls


async def test_a_negotiated_pair_compiles_once(compiled: list[tuple[int, frozenset[str]]]) -> None:
    await wire.warm_codecs(294, frozenset())
    await wire.warm_codecs(294, frozenset())
    assert compiled == [(294, frozenset())]


async def test_compile_on_use_compiles_no_pair(compiled: list[tuple[int, frozenset[str]]]) -> None:
    wire.compile_on_use()
    await wire.warm_codecs(294, frozenset())
    assert compiled == []


def test_a_server_starts_warm_by_default() -> None:
    assert PynixdSettings(unix_path=None).warm_start
