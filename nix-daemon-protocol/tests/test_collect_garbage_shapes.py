"""`CollectGarbage` has two wire shapes, and a feature name picks between them.

Nix 2.35 sends its paths as a `GCPaths` under `delete-dead-specific-referrers`
(`daemon.cc:745`), and as a bare set without it. pynixd decodes a recording
of two Nix 2.35 peers, which negotiate the feature between them.
"""

from __future__ import annotations

import re

import pytest

from nix_daemon_protocol import (
    FEATURE_DELETE_DEAD_SPECIFIC_REFERRERS,
    PROTOCOL_VERSION,
    STDERR_LAST,
    CollectGarbageRequest,
    CollectGarbageResponse,
    GCAction,
    GCPaths,
    StorePath,
    WholeStore,
    wire_message,
)
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.exceptions import DaemonProtocolError
from nix_daemon_protocol.io import BytesReader, BytesWriter

ANSI = re.compile(r"\x1b\[[0-9;]*m")
PATH = "/nix/store/00000000000000000000000000000000-x"
FEATURES = frozenset({FEATURE_DELETE_DEAD_SPECIFIC_REFERRERS})


def _u64(n: int) -> bytes:
    return n.to_bytes(8, "little")


def _request(
    *, paths_to_delete: set[StorePath] | None = None, gc_paths: GCPaths | None = None
) -> CollectGarbageRequest:
    return CollectGarbageRequest(
        action=GCAction.RETURN_DEAD,
        paths_to_delete=paths_to_delete or set(),
        gc_paths=gc_paths,
        ignore_liveness=False,
        max_freed=0,
        obsolete1=0,
        obsolete2=0,
        obsolete3=0,
    )


async def _bytes(request: CollectGarbageRequest, features: frozenset[str]) -> bytes:
    writer = BytesWriter("test")
    await request.to_writer(WriteContext(writer=writer, version=PROTOCOL_VERSION, features=features))
    return writer.get_bytes()


@pytest.mark.anyio
async def test_the_whole_store_is_one_tag_under_the_feature() -> None:
    """Action, tag 1, then the five integers: nothing between them."""
    raw = await _bytes(_request(gc_paths=GCPaths(whole_store=WholeStore.WHOLE_STORE)), FEATURES)
    assert raw == _u64(20) + _u64(GCAction.RETURN_DEAD) + _u64(1) + _u64(0) * 5


@pytest.mark.anyio
async def test_named_paths_read_back_under_the_feature() -> None:
    request = _request(
        gc_paths=GCPaths(whole_store=WholeStore.SPECIFIC_PATHS, paths={StorePath(PATH)}, delete_referrers=True)
    )
    raw = await _bytes(request, FEATURES)

    read = await CollectGarbageRequest.from_reader(
        ReadContext(reader=BytesReader(raw[8:]), version=PROTOCOL_VERSION, features=FEATURES),
    )
    assert read.gc_paths == GCPaths(
        whole_store=WholeStore.SPECIFIC_PATHS, paths={StorePath(PATH)}, delete_referrers=True
    )
    assert read.max_freed == 0


@pytest.mark.anyio
async def test_the_floor_shape_is_a_bare_set() -> None:
    """With no feature, the bytes are the ones Nix 2.34 reads."""
    raw = await _bytes(_request(paths_to_delete={StorePath(PATH)}), frozenset())

    read = await CollectGarbageRequest.from_reader(
        ReadContext(reader=BytesReader(raw[8:]), version=PROTOCOL_VERSION),
    )
    assert read.paths_to_delete == {StorePath(PATH)}
    assert read.gc_paths is None


def test_an_empty_set_is_the_whole_store_for_a_collection() -> None:
    """`daemon.cc:748` of Nix 2.35 reads the bare set this way."""
    both = _request(paths_to_delete=set()).with_both_shapes()
    assert both.gc_paths == GCPaths(whole_store=WholeStore.WHOLE_STORE)


def test_named_paths_fill_both_fields() -> None:
    specific = CollectGarbageRequest(
        action=GCAction.DELETE_SPECIFIC,
        gc_paths=GCPaths(paths={StorePath(PATH)}),
        ignore_liveness=False,
        max_freed=0,
        obsolete1=0,
        obsolete2=0,
        obsolete3=0,
    )
    both = specific.with_both_shapes()
    assert both.paths_to_delete == {StorePath(PATH)}
    assert not both.needs_the_feature()


def test_what_the_bare_set_cannot_say_needs_the_feature() -> None:
    """A 2.34 daemon reads `DELETE_DEAD` with paths as every dead path (`gc.cc:698`)."""
    referrers = _request(gc_paths=GCPaths(paths={StorePath(PATH)}, delete_referrers=True))
    dead = CollectGarbageRequest(
        action=GCAction.DELETE_DEAD,
        paths_to_delete={StorePath(PATH)},
        ignore_liveness=False,
        max_freed=0,
        obsolete1=0,
        obsolete2=0,
        obsolete3=0,
    )
    assert referrers.needs_the_feature()
    assert dead.needs_the_feature()
    assert not _request(gc_paths=GCPaths(whole_store=WholeStore.WHOLE_STORE)).needs_the_feature()


@pytest.mark.anyio
async def test_a_request_built_with_the_bare_set_writes_under_the_feature() -> None:
    """A caller that names only the old field still writes to a peer of the new shape."""
    raw = await _bytes(_request(paths_to_delete=set()), FEATURES)
    assert raw == _u64(20) + _u64(GCAction.RETURN_DEAD) + _u64(1) + _u64(0) * 5


@pytest.fixture(params=["compiled", "interpreted"])
def codec(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    if request.param == "interpreted":
        monkeypatch.setattr(wire_message, "_compiled_or_none", lambda *_, **__: None)
    return str(request.param)


@pytest.mark.anyio
@pytest.mark.usefixtures("codec")
@pytest.mark.parametrize(
    ("fields", "features", "words"),
    [
        # `daemon.cc:792`: `ignoreLiveness` is `readNum<bool>`, then three `readInt`.
        ([0, 2, 0, 0, 0, 0], frozenset(), "serialised integer 2 is too large for type 'b'"),
        ([0, 0, 0, 1 << 32, 0, 0], frozenset(), "serialised integer 4294967296 is too large for type 'j'"),
        # `worker-protocol.cc:604`: the tag is a `uint8_t`, and only 0 and 1 name a shape.
        ([2], FEATURES, "Invalid whole store indicator from remote"),
        ([256], FEATURES, "serialised integer 256 is too large for type 'h'"),
        # `worker-protocol.cc:593`: `deleteReferrers` is `readNum<bool>`.
        ([0, 0, 2], FEATURES, "serialised integer 2 is too large for type 'b'"),
    ],
    ids=["ignore-liveness", "obsolete", "tag", "tag-width", "delete-referrers"],
)
async def test_a_field_nix_refuses_is_refused_in_nix_words(
    fields: list[int], features: frozenset[str], words: str
) -> None:
    raw = b"".join(map(_u64, [GCAction.RETURN_DEAD, *fields, 0, 0, 0, 0, 0, 0]))
    with pytest.raises(DaemonProtocolError) as refused:
        await CollectGarbageRequest.from_reader(
            ReadContext(reader=BytesReader(raw), version=PROTOCOL_VERSION, features=features)
        )
    assert ANSI.sub("", str(refused.value)) == words


def _string(text: str) -> bytes:
    data = text.encode()
    return _u64(len(data)) + data + b"\0" * (-len(data) % 8)


@pytest.mark.anyio
@pytest.mark.usefixtures("codec")
async def test_a_dead_path_answer_names_entries_that_are_not_store_paths() -> None:
    """`GCResults::paths` is a `StringSet` (`gc-store.hh:69`): `--print-dead` lists `.tmp-link-N` too."""
    link = "/nix/store/.tmp-link-1234-5678"
    raw = _u64(STDERR_LAST) + _u64(2) + _string(PATH) + _string(link) + _u64(42) + _u64(0)

    read = await CollectGarbageResponse.from_reader(
        ReadContext(reader=BytesReader(raw), version=PROTOCOL_VERSION),
    )

    assert read.paths_deleted == {PATH, link}
    assert read.bytes_freed == 42
