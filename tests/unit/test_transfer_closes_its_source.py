"""A transfer that fails closes the source's NAR read before its error leaves.

The read holds a connection of the source's pool. The destination's writer reads the NARs and stops at the
first error, here the "database is locked" of a busy store, so the transfer that made the reads closes them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest

from pynixd.store.abilities import WritableStore
from pynixd.store.transfer import _send_nars
from tests.unit.test_transfer_refuses_an_unsized_path import _info

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.source import Source


class _Source:
    store_id = "source"

    def __init__(self) -> None:
        self.opened = 0
        self.closed = 0

    async def read_nar(self, _path: object, _nar_size: int) -> AsyncIterator[bytes]:
        self.opened += 1
        try:
            yield b"nar"
            yield b"more"
        finally:
            self.closed += 1


@WritableStore.register
class _LockedStore:
    store_id = "destination"

    async def add_multiple_to_store(
        self, _count: int, paths: AsyncIterator[tuple[ValidPathInfo, Source]], *, dont_check_sigs: bool
    ) -> None:
        assert dont_check_sigs
        async for _, nar in paths:
            assert await nar.read(3) == b"nar"
            raise OSError("database is locked")


async def test_a_refused_add_closes_the_read_it_was_at() -> None:
    source = _Source()
    with pytest.raises(OSError, match="database is locked"):
        await _send_nars(
            cast("Any", source), cast("Any", _LockedStore()), [_info("a", nar_size=96), _info("b", nar_size=96)], None
        )
    assert (source.opened, source.closed) == (1, 1)
