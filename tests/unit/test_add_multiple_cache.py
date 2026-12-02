"""AddMultipleToStore leaves no info the client sent in the path-info cache.

`addToStore` skips a path the store already holds (`local-store.cc:1054`),
so the info a client sends for such a path is not the path's info. Cached, it
answered `QueryPathInfo` for 300 s with the client's signatures and deriver.
nixidae/security#58; the narinfo upload had the same fault (#3).
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.constants import PROTOCOL_VERSION
from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd.store import daemon_writes
from pynixd.store.base import Store
from pynixd.store.daemon_writes import DaemonWrites
from pynixd.wire import BytesWriter

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

PATH = StorePath("/nix/store/00000000000000000000000000000001-probe")
NAR = b"\0" * 8


class _Bytes:
    def __init__(self, data: bytes) -> None:
        self._data = data

    async def read(self, n: int) -> bytes:
        chunk, self._data = self._data[:n], self._data[n:]
        return chunk


class _Daemon:
    """A store whose daemon takes the stream and answers nothing."""

    path_info_cache: dict[str, ValidPathInfo]
    add_path_info = Store.add_path_info
    add_path_infos = Store.add_path_infos
    forget_path_info = Store.forget_path_info

    def __init__(self) -> None:
        self.path_info_cache = {}
        self.w = BytesWriter("test")
        self.version = PROTOCOL_VERSION
        self.standard_features: frozenset[str] = frozenset()

    async def apply_options(self, _options: Any) -> None:
        return

    async def send_request(self, _request: Any) -> None:
        return

    @asynccontextmanager
    async def transfer_conn(self, _options: Any = None) -> AsyncIterator[_Daemon]:
        yield self


async def _sent(send: Callable[[Callable[[], Awaitable[bool]]], Awaitable[None]], *_: Any) -> None:
    async def go_on() -> bool:
        return True

    await send(go_on)


def _info(sigs: set[Signature]) -> ValidPathInfo:
    return ValidPathInfo(
        path=PATH,
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash="0" * 64),
            references=set(),
            registration_time=Time(ts=0),
            nar_size=len(NAR),
            ultimate=False,
            sigs=sigs,
            ca=ContentAddress(""),
        ),
    )


@pytest.mark.anyio
async def test_the_stores_own_info_is_dropped_not_replaced(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(daemon_writes, "_answer_beside_send", _sent)
    daemon = _Daemon()
    daemon.path_info_cache[str(PATH)] = _info(set())
    claimed = _info({Signature("cache.example.org-1:" + "A" * 86 + "==")})

    async def paths() -> AsyncIterator[tuple[ValidPathInfo, _Bytes]]:
        yield claimed, _Bytes(NAR)

    sent = await DaemonWrites(cast("Any", daemon)).add_multiple_to_store(1, cast("Any", paths()))

    assert sent == [claimed]
    assert str(PATH) not in daemon.path_info_cache
