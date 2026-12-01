"""A client's request, as far as the daemon reads it before work starts: pynixd's readers against Nix's
(nixidae/nixidae#1709).

`BuildPaths` and `BuildPathsWithResults` carry `DerivedPaths`, then a `BuildMode` (`daemon.cc:585`). huggorm's
`Store.read_derived_paths_wire` and `read_build_mode_wire` run Nix's readers, in that order, on the bytes that
`BuildPathsRequest.from_reader` reads. `QueryMissing` carries the `DerivedPaths` alone. `AddToStore` starts with a
name, a method and an algorithm, the references and a repair flag (`daemon.cc:452`). `AddMultipleToStore`,
`AddToStoreNar`, `VerifyStore` and `QueryValidPaths` carry flags and a `readInt`. `CollectGarbage` starts with a
`GCAction`, `read_gc_action_wire`. `SetOptions` reads twelve numbers and the overrides, `AddBuildLog` a base name and
`AddPermRoot` a store path and a root. Both sides accept and agree, or both refuse in the same words, except where a
lane's words differ from master's (`parsers.words_compare`). Each case runs on both of pynixd's codecs, which must
agree.

Each case draws the daemon's experimental features: a nested derived path needs `dynamic-derivations`.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import anyio
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import given, reject, settings, strategies as st

from nix_daemon_protocol import wire_message
from nix_daemon_protocol.add_build_log import AddBuildLogRequest
from nix_daemon_protocol.add_multiple_to_store import AddMultipleToStoreRequest
from nix_daemon_protocol.add_perm_root import AddPermRootRequest
from nix_daemon_protocol.add_to_store import AddToStoreRequest
from nix_daemon_protocol.add_to_store_nar import AddToStoreNarRequest
from nix_daemon_protocol.build_paths import BuildPathsRequest
from nix_daemon_protocol.collect_garbage import CollectGarbageRequest
from nix_daemon_protocol.context import ReadContext
from nix_daemon_protocol.exceptions import DaemonProtocolError
from nix_daemon_protocol.query_missing import QueryMissingRequest
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.set_options import SetOptionsRequest
from nix_daemon_protocol.verify_store import VerifyStoreRequest
from tests.client.parsers import (
    ANSI,
    CHECKS_THE_DASH,
    EMPTY_PATH_ABORTS,
    EXTENDED,
    NO_DASH,
    STANDARD,
    TAKES_MEMORY,
    TOO_BIG,
    Give,
    Lengths,
    base_skips_the_dash,
    enc,
    frame,
    skips_the_dash,
    text_of,
    words_compare,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from typing import Any

    from nix_daemon_protocol.wire_ops import WireRequest

STORE = huggorm.Store("dummy://")
GOOD = f"/nix/store/{'a' * 32}-x"
DRV = f"/nix/store/{'b' * 32}-y.drv"
PATHS = [GOOD, DRV, f"{DRV}!out", f"{DRV}!*", f"{DRV}!out,dev", f"{DRV}!out!lib", f"{DRV}!out!*", f"{DRV}!a!b!c",
         f"{DRV}!", f"{DRV}!!", f"{DRV}!a b", f"{DRV}!out!", f"{GOOD}!out", "", "!out", "/nix/store/",
         f"/nix/store/{'a' * 31}-x", f"/nix/store/{'a' * 32}0x", f"/other/{'a' * 32}-x", f"{GOOD}/y",
         f"/nix/store/{'e' * 32}-x!out!lib"]  # fmt: skip
NUMBERS = [0, 1, 2, 3, 4, 255, 256, (1 << 32) - 1, 1 << 32, (1 << 64) - 1]
XP = ["dynamic-derivations"]
V38 = (1 << 8) | 38


@dataclass(frozen=True)
class Case:
    data: bytes
    version: int
    features: frozenset[str]


def _mutated(draw: st.DrawFn, tokens: list[bytes | int], pieces: st.SearchStrategy[bytes | int]) -> bytes:
    """*tokens* with up to two token edits and a cut, a changed byte or bytes after it."""
    for _ in range(draw(st.integers(0, 2))):
        at = draw(st.integers(0, len(tokens)))
        edit = draw(st.sampled_from(("insert", "delete", "replace")))
        piece = draw(pieces)
        tokens[at : at + (edit != "insert")] = [] if edit == "delete" else [piece]
    data = b"".join(map(frame, tokens))
    match draw(st.integers(0, 5)):
        case 0:
            data = data[: draw(st.integers(0, len(data)))]
        case 1 if data:
            at = draw(st.integers(0, len(data) - 1))
            data = data[:at] + bytes([draw(st.integers(0, 255))]) + data[at + 1 :]
        case 2:
            data += draw(st.binary(min_size=1, max_size=9))
        case _:
            pass
    return data


@st.composite
def build_requests(draw: st.DrawFn) -> Case:
    """Derived paths and a mode, mutated."""
    paths = draw(st.lists(st.sampled_from(PATHS), max_size=3))
    tokens: list[bytes | int] = [len(paths), *map(enc, paths), draw(st.sampled_from(NUMBERS))]
    data = _mutated(draw, tokens, st.one_of(st.sampled_from(NUMBERS), st.sampled_from(PATHS).map(enc)))
    return Case(data, (1 << 8) | draw(st.integers(35, 38)), frozenset(draw(st.sets(st.sampled_from(XP)))))


@dataclass(frozen=True)
class Read:
    """An accepted request, field by field, and the bytes Nix's readers left."""

    fields: tuple[object, ...]
    left: int


@dataclass(frozen=True)
class Refusal:
    why: str
    longest: int = field(default=0, compare=False)
    """pynixd's alone: the longest string length its reader met."""


@pytest.fixture(scope="module", autouse=True)
def _restore_features() -> Iterator[None]:
    features = huggorm.get_setting("experimental-features")
    try:
        yield
    finally:
        huggorm.set_setting("experimental-features", features)


class Numbers(huggorm.Source):  # type: ignore[misc]  # the type gate has no huggorm; see default.nix
    """The bytes of a fixed case whose string lengths are all small: `Give` would hold back a large flag or number in
    `TAKES_MEMORY` for nothing."""

    def __init__(self, data: bytes) -> None:
        super().__init__()
        self.data = data
        self.too_big = False

    def read(self, n: int) -> bytes:
        out: bytes = self.data[:n]
        self.data = self.data[n:]
        return out


def nix(
    case: Case, read: Callable[[Give | Numbers], tuple[object, ...]], source_type: type[Give | Numbers] = Give
) -> Read | Refusal:
    huggorm.set_setting("experimental-features", " ".join(sorted(case.features)))
    source = source_type(case.data)
    try:
        fields = read(source)
    except NixError as error:
        if source.too_big:
            reject()
        why = text_of(error)
        return Refusal("EOF" if why == "the Source ended" else why)
    if source.too_big:
        reject()
    return Read(fields, len(source.data))


def nix_build_request(case: Case) -> Read | Refusal:
    def read(source: Give | Numbers) -> tuple[object, ...]:
        paths = STORE.read_derived_paths_wire(source, case.version, [])
        mode = STORE.read_build_mode_wire(source, case.version, [])
        # huggorm answers a word as a `str`.
        return (tuple(STORE.print_derived_path(p) for p in paths), str(mode))

    return nix(case, read)


def nix_query_missing(case: Case) -> Read | Refusal:
    def read(source: Give | Numbers) -> tuple[object, ...]:
        paths = STORE.read_derived_paths_wire(source, case.version, [])
        return (frozenset(STORE.print_derived_path(p) for p in paths),)

    return nix(case, read)


def _pynixd_reads[R: WireRequest](
    case: Case, request_type: type[R], fields: Callable[[R], tuple[object, ...]]
) -> Read | Refusal:
    reader = Lengths(case.data)
    context = ReadContext(reader=reader, version=case.version, experimental_features=case.features)
    try:
        request = anyio.run(request_type.from_reader, context)
    except EOFError:
        return Refusal("EOF", reader.longest)
    except (ValueError, DaemonProtocolError) as error:
        return Refusal(ANSI.sub("", str(error)), reader.longest)
    return Read(fields(request), len(reader.remaining()))


def pynixd_on_one_codec(case: Case) -> Read | Refusal:
    return _pynixd_reads(
        case,
        BuildPathsRequest,
        lambda request: (tuple(p.to_string() for p in request.derived_paths), request.build_mode.name.lower()),
    )


def pynixd_interpreted(case: Case) -> Read | Refusal:
    with _interpreted():
        return pynixd_on_one_codec(case)


@contextmanager
def _interpreted() -> Iterator[None]:
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(wire_message, "_compiled_or_none", lambda *_, **__: None)
        yield


CODECS: tuple[Callable[[Case], Read | Refusal], ...] = (pynixd_on_one_codec, pynixd_interpreted)


def pynixd_query_missing(case: Case) -> Read | Refusal:
    # A set: pynixd collapses a repeated path, and `queryMissing` answers in sets.
    return _pynixd_reads(
        case, QueryMissingRequest, lambda request: (frozenset(p.to_string() for p in request.derived_paths),)
    )


def pynixd_query_missing_interpreted(case: Case) -> Read | Refusal:
    with _interpreted():
        return pynixd_query_missing(case)


QUERY_MISSING_CODECS: tuple[Callable[[Case], Read | Refusal], ...] = (
    pynixd_query_missing,
    pynixd_query_missing_interpreted,
)


def pynixd(case: Case, codecs: tuple[Callable[[Case], Read | Refusal], ...]) -> Read | Refusal:
    """The answer of each codec in *codecs*, which must agree."""
    first, *others = (codec(case) for codec in codecs)
    assert all(other == first for other in others), (first, others)
    return first


def compare(
    case: Case,
    codecs: tuple[Callable[[Case], Read | Refusal], ...] = CODECS,
    nix_reads: Callable[[Case], Read | Refusal] = nix_build_request,
) -> None:
    ours = pynixd(case, codecs)
    if isinstance(ours, Refusal) and ours.longest in TOO_BIG:
        reject()
    if EMPTY_PATH_ABORTS and isinstance(ours, Refusal) and ours.why == "empty path is not a valid store path":
        # pynixd reads in Nix's order, so Nix 2.34 reaches the same empty path, and its `canonPath` asserts.
        reject()
    if not CHECKS_THE_DASH and isinstance(ours, Refusal) and NO_DASH in ours.why:
        # The NIX-DEFECT of `check_base`: Nix 2.34 reads a hash with no `-` after it. Nix is not asked.
        return
    theirs = nix_reads(case)
    assert type(ours) is type(theirs), (ours, theirs)
    if isinstance(ours, Refusal) and isinstance(theirs, Refusal):
        if words_compare(theirs.why):
            assert ours.why == theirs.why
        return
    assert ours == theirs


def _request(*paths: str, mode: int = 0) -> bytes:
    return b"".join(map(frame, [len(paths), *map(enc, paths), mode]))


NESTED = frozenset(XP)


@pytest.mark.parametrize(
    "case",
    [
        Case(_request(GOOD, f"{DRV}!out,dev") + b"after", V38, frozenset()),
        Case(_request(f"{DRV}!out!lib"), V38, frozenset()),
        Case(_request(f"{DRV}!out!lib"), V38, NESTED),
        Case(_request(f"{DRV}!out!a b"), V38, frozenset()),
        Case(_request(f"/other/{'a' * 32}-x!out!lib"), V38, frozenset()),
        Case(_request(GOOD, mode=2), V38, frozenset()),
        Case(_request(GOOD, mode=3), V38, frozenset()),
        Case(_request(GOOD, mode=256), V38, frozenset()),
        Case(_request(GOOD, mode=(1 << 64) - 1), V38, frozenset()),
        Case(_request(GOOD)[:-4], V38, frozenset()),
        Case(frame(1 << 60) + frame(enc(GOOD)), V38, frozenset()),
    ],
    ids=[
        "two",
        "nested",
        "nested-enabled",
        "nested-bad-outputs",
        "nested-bad-path",
        "check",
        "mode-3",
        "mode-256",
        "mode-max",
        "cut",
        "count",
    ],
)
def test_a_known_build_request_reads_the_same(case: Case) -> None:
    compare(case)


# One codec per drawn example, and fewer examples than `EXTENDED`: a refusal costs about 55 ms in the test guest, most
# of it the traceback pynixd logs (nixidae/nixidae#1741). 20 000 examples took 1100 s of the client phase's 2400 s,
# where every other parser test together takes about 1300 s (2026-12-01). The fixed cases above read both codecs.
_one_codec = st.sampled_from(CODECS).map(lambda codec: (codec,))
_EXTENDED_BUILD_REQUESTS = settings(EXTENDED, max_examples=4000)


@STANDARD
@given(case=build_requests(), codecs=_one_codec)
def test_a_build_request_reads_the_same_sample(case: Case, codecs: tuple[Callable[[Case], Read | Refusal]]) -> None:
    compare(case, codecs)


@pytest.mark.extended
@_EXTENDED_BUILD_REQUESTS
@given(case=build_requests(), codecs=_one_codec)
def test_a_build_request_reads_the_same(case: Case, codecs: tuple[Callable[[Case], Read | Refusal]]) -> None:
    compare(case, codecs)


def _paths(*paths: str) -> bytes:
    return b"".join(map(frame, [len(paths), *map(enc, paths)]))


@pytest.mark.parametrize(
    "case",
    [
        Case(_paths(GOOD, f"{DRV}!out,dev") + b"after", V38, frozenset()),
        Case(_paths(GOOD, GOOD, f"{DRV}!*"), V38, frozenset()),
        Case(_paths(f"{DRV}!out!lib"), V38, frozenset()),
        Case(_paths(f"{DRV}!out!lib"), V38, NESTED),
        Case(_paths(f"{DRV}!"), V38, frozenset()),
        Case(_paths(GOOD)[:-4], V38, frozenset()),
        Case(frame(1 << 60) + frame(enc(GOOD)), V38, frozenset()),
    ],
    ids=["two", "repeated", "nested", "nested-enabled", "no-outputs", "cut", "count"],
)
def test_a_known_query_missing_reads_the_same(case: Case) -> None:
    """`QueryMissing` reads `DerivedPaths` alone (`daemon.cc:1008`)."""
    compare(case, QUERY_MISSING_CODECS, nix_query_missing)


@STANDARD
@given(case=build_requests())
def test_a_query_missing_reads_the_same_sample(case: Case) -> None:
    """The build mode a drawn case ends with is bytes `QueryMissing` leaves unread."""
    compare(case, QUERY_MISSING_CODECS, nix_query_missing)


NAMES = ["x", "x.drv", "", "a b", ".x", "é", "-x"]
CAMS = ["text:sha256", "fixed:r:sha256", "fixed:git:sha1", "fixed:sha512", "", "nonsense"]
STORE_PATHS = [GOOD, DRV, "", "/nix/store/", f"/other/{'a' * 32}-x", f"/nix/store/{'a' * 31}-x", f"{GOOD}/y"]


@st.composite
def add_to_store_headers(draw: st.DrawFn) -> Case:
    """A name, a method and an algorithm, references and a repair flag, mutated. Without `provenance`."""
    refs = draw(st.lists(st.sampled_from(STORE_PATHS), max_size=3))
    tokens: list[bytes | int] = [
        enc(draw(st.sampled_from(NAMES))),
        enc(draw(st.sampled_from(CAMS))),
        len(refs),
        *map(enc, refs),
        draw(st.sampled_from(NUMBERS)),
    ]
    data = _mutated(draw, tokens, st.one_of(st.sampled_from(NUMBERS), st.sampled_from(STORE_PATHS).map(enc)))
    return Case(data, (1 << 8) | draw(st.integers(35, 38)), frozenset())


def nix_add_to_store(case: Case) -> Read | Refusal:
    def read(source: Give | Numbers) -> tuple[object, ...]:
        name = huggorm.read_string(source)
        cam = huggorm.read_string(source)
        refs = STORE.read_store_paths_wire(source, case.version, [])
        return (name, cam, tuple(sorted(STORE.print_store_path(p) for p in refs)), huggorm.read_bool(source))

    return nix(case, read)


def pynixd_add_to_store(case: Case) -> Read | Refusal:
    return _pynixd_reads(
        case,
        AddToStoreRequest,
        lambda r: (enc(r.path_name), enc(r.cam), tuple(sorted(str(p) for p in r.references)), r.repair),
    )


def pynixd_add_to_store_interpreted(case: Case) -> Read | Refusal:
    with _interpreted():
        return pynixd_add_to_store(case)


ADD_TO_STORE_CODECS: tuple[Callable[[Case], Read | Refusal], ...] = (
    pynixd_add_to_store,
    pynixd_add_to_store_interpreted,
)


def _header(name: str, cam: str, *refs: str, repair: int = 0) -> bytes:
    return b"".join(map(frame, [enc(name), enc(cam), len(refs), *map(enc, refs), repair]))


@pytest.mark.parametrize(
    "case",
    [
        Case(_header("x", "text:sha256", GOOD, DRV) + b"frames", V38, frozenset()),
        Case(_header("x", "text:sha256", GOOD, GOOD), V38, frozenset()),
        Case(_header("x", "nonsense", repair=1), V38, frozenset()),
        Case(_header("x", "text:sha256", repair=2), V38, frozenset()),
        Case(_header("x", "text:sha256", f"/other/{'a' * 32}-x"), V38, frozenset()),
        Case(frame(b"\xffx") + frame(enc("text:sha256")) + frame(0) + frame(0), V38, frozenset()),
        Case(frame(b"x") + frame(b"text:sha256")[:-1] + b"\1" + frame(0) + frame(0), V38, frozenset()),
        Case(_header("x", "text:sha256")[:-3], V38, frozenset()),
    ],
    ids=["two-refs", "repeated-ref", "cam-unread", "repair-2", "bad-ref", "not-utf-8", "padding", "cut"],
)
def test_a_known_add_to_store_header_reads_the_same(case: Case) -> None:
    compare(case, ADD_TO_STORE_CODECS, nix_add_to_store)


@STANDARD
@given(case=add_to_store_headers())
def test_an_add_to_store_header_reads_the_same_sample(case: Case) -> None:
    compare(case, ADD_TO_STORE_CODECS, nix_add_to_store)


def _both_codecs[R: WireRequest](
    case: Case, request_type: type[R], fields: Callable[[R], tuple[object, ...]]
) -> Read | Refusal:
    def interpreted(case: Case) -> Read | Refusal:
        with _interpreted():
            return _pynixd_reads(case, request_type, fields)

    return pynixd(case, (lambda case: _pynixd_reads(case, request_type, fields), interpreted))


FLAGS = [(0, 0), (1, 0), (0, 1), (1, 1), (2, 0), (0, 2), (1 << 32, 1), ((1 << 64) - 1, 0)]
TWO_FLAGS: dict[str, tuple[type[WireRequest], Callable[[Any], tuple[object, ...]]]] = {
    "AddMultipleToStore": (AddMultipleToStoreRequest, lambda r: (r.repair, r.dont_check_sigs)),
    "VerifyStore": (VerifyStoreRequest, lambda r: (r.check_contents, r.repair)),
}


@pytest.mark.parametrize("op", TWO_FLAGS)
@pytest.mark.parametrize(
    "data", [*(frame(a) + frame(b) for a, b in FLAGS), frame(1) + frame(0)[:3]], ids=[*map(str, FLAGS), "cut"]
)
def test_two_flags_read_the_same(op: str, data: bytes) -> None:
    """`AddMultipleToStore` and `VerifyStore` start with two flags, `conn.from >> a >> b` (`daemon.cc:538`, `:929`):
    `readNum<bool>` each."""
    case = Case(data, V38, frozenset())
    theirs = nix(case, lambda source: (huggorm.read_bool(source), huggorm.read_bool(source)), Numbers)
    assert _both_codecs(case, *TWO_FLAGS[op]) == theirs


SOME_PATH_INFO = b"".join(map(frame, [enc(GOOD), b"", b"0" * 63 + b"1", 0, 0, 7, 0, 0, b""]))
"""`GOOD`, no deriver, a hash, no references, a time of 0, a size of 7, not ultimate, no signatures, no address."""


@pytest.mark.parametrize("flags", [*FLAGS, None], ids=[*map(str, FLAGS), "cut"])
def test_add_to_store_nar_reads_the_same(flags: tuple[int, int] | None) -> None:
    """`AddToStoreNar` reads a path info in `Serialise<ValidPathInfo>`'s order, then two flags (`daemon.cc:958`)."""
    data = SOME_PATH_INFO + (frame(1) + frame(0)[:3] if flags is None else frame(flags[0]) + frame(flags[1]))
    case = Case(data, V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        info = STORE.read_path_info_wire(source, case.version, [])
        return (STORE.print_store_path(info.path()), huggorm.read_bool(source), huggorm.read_bool(source))

    ours = _both_codecs(case, AddToStoreNarRequest, lambda r: (str(r.info.path), r.repair, r.dont_check_sigs))
    assert ours == nix(case, read, Numbers)


@pytest.mark.parametrize("substitute", [*NUMBERS, None], ids=[*map(str, NUMBERS), "cut"])
def test_query_valid_paths_reads_the_same(substitute: int | None) -> None:
    """`QueryValidPaths` reads a set of store paths, then `readInt`; any number but 0 substitutes (`daemon.cc:375`)."""
    data = frame(2) + frame(enc(DRV)) + frame(enc(GOOD)) + (frame(0)[:5] if substitute is None else frame(substitute))
    case = Case(data, V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        paths = STORE.read_store_paths_wire(source, case.version, [])
        return (tuple(sorted(STORE.print_store_path(p) for p in paths)), huggorm.read_int(source) != 0)

    ours = _both_codecs(
        case, QueryValidPathsRequest, lambda r: (tuple(sorted(str(p) for p in r.paths)), bool(r.substitute))
    )
    assert ours == nix(case, read, Numbers)


GC_REST = frame(0) + frame(0) + frame(0) + frame(0) + frame(0) + frame(0)
"""The rest of a `CollectGarbage` request without `delete-dead-specific-referrers`: no paths, `ignoreLiveness`,
`maxFreed` and the three obsolete fields. Nix's reader of the action reads none of it."""


@pytest.mark.parametrize("data", [*(frame(n) for n in NUMBERS), frame(0)[:5]], ids=[*map(str, NUMBERS), "cut"])
def test_a_gc_action_reads_the_same(data: bytes) -> None:
    rest = GC_REST if len(data) == 8 else b""
    case = Case(data + rest, V38, frozenset())
    theirs = nix(case, lambda source: (str(STORE.read_gc_action_wire(source, case.version, [])),), Numbers)
    reader = Lengths(case.data)
    context = ReadContext(reader=reader, version=case.version, experimental_features=case.features)
    try:
        request = anyio.run(CollectGarbageRequest.from_reader, context)
    except EOFError:
        ours: Read | Refusal = Refusal("EOF")
    except (ValueError, DaemonProtocolError) as error:
        ours = Refusal(ANSI.sub("", str(error)))
    else:
        ours = Read((request.action.name.lower().replace("_", "-"),), len(rest))
    assert ours == theirs


READ_VERBOSITY = getattr(STORE, "read_verbosity_wire", None)
"""Nix's `Serialise<Verbosity>::read`, on a lane that has it: master. Nix 2.34, 2.35 and Determinate 3.24 cast
`readInt` to a level with no clamp. A level above `lvlVomit` logs what `lvlVomit` logs there, because each log call tests `level <= verbosity`."""
VOMIT = 7
SMALL = [n for n in NUMBERS if n not in TAKES_MEMORY]
"""The numbers `Give` hands Nix. The fixed cases take the rest through `Numbers`."""
SETTINGS = ["cores", "", "é", "\udcff", "a b"]


def _set_options(numbers: list[int], overrides: list[tuple[str, str]]) -> list[bytes | int]:
    return [*numbers, len(overrides), *(enc(text) for pair in overrides for text in pair)]


@st.composite
def set_options_requests(draw: st.DrawFn) -> Case:
    """Twelve numbers and the overrides, a name repeated now and then, mutated."""
    numbers = draw(st.lists(st.sampled_from(SMALL), min_size=12, max_size=12))
    overrides = draw(st.lists(st.tuples(st.sampled_from(SETTINGS), st.sampled_from(SETTINGS)), max_size=3))
    pieces = st.one_of(st.sampled_from(SMALL), st.sampled_from(SETTINGS).map(enc))
    data = _mutated(draw, _set_options(numbers, overrides), pieces)
    return Case(data, (1 << 8) | draw(st.integers(35, 38)), frozenset())


def nix_set_options(case: Case, source_type: type[Give | Numbers] = Give) -> Read | Refusal:
    """The reads of `daemon.cc:836`: each number is `readInt`, a build is verbose when its verbosity is 0, and the
    overrides `emplace` into a `StringMap`, so a repeated name keeps its first value."""

    def read(source: Give | Numbers) -> tuple[object, ...]:
        head = [huggorm.read_int(source) for _ in range(3)]
        if READ_VERBOSITY is None:
            verbosity = min(huggorm.read_int(source), VOMIT)
        else:
            verbosity = READ_VERBOSITY(source, case.version, [])
        rest = [huggorm.read_int(source) for _ in range(8)]
        rest[3] = rest[3] == 0
        overrides: dict[bytes, bytes] = {}
        for _ in range(huggorm.read_int(source)):
            name = huggorm.read_string(source)
            overrides.setdefault(name, huggorm.read_string(source))
        return (*head, verbosity, *rest, tuple(sorted(overrides.items())))

    return nix(case, read, source_type)


def _set_options_fields(r: SetOptionsRequest) -> tuple[object, ...]:
    return (
        r.keep_failed,
        r.keep_going,
        r.try_fallback,
        int(r.verbosity),
        r.max_build_jobs,
        int(r.max_silent_time),
        r.obsolete_use_build_hook,
        r.build_verbosity == 0,
        r.obsolete_log_type,
        r.obsolete_print_build_trace,
        r.build_cores,
        r.use_substitutes,
        tuple(sorted((enc(name), enc(value)) for name, value in r.overrides.items())),
    )


ZEROS = [0] * 12


def _with(at: int, number: int) -> list[int]:
    numbers = list(ZEROS)
    numbers[at] = number
    return numbers


@pytest.mark.parametrize(
    "data",
    [
        *(
            b"".join(map(frame, _set_options(_with(at, n), [])))
            for at in range(12)
            for n in (7, 8, (1 << 32) - 1, 1 << 32)
        ),
        b"".join(map(frame, _set_options(ZEROS, [("cores", "1"), ("cores", "2")]))),
        b"".join(map(frame, [*ZEROS, 1 << 32])),
        b"".join(map(frame, [*ZEROS, 1, b"\xff", b""])),
        b"".join(map(frame, ZEROS))[:-3],
    ],
    ids=[
        *(f"{at}-{n}" for at in range(12) for n in ("7", "8", "2^32-1", "2^32")),
        "repeated-name",
        "count-2^32",
        "not-utf-8",
        "cut",
    ],
)
def test_a_known_set_options_reads_the_same(data: bytes) -> None:
    case = Case(data, V38, frozenset())
    assert _both_codecs(case, SetOptionsRequest, _set_options_fields) == nix_set_options(case, Numbers)


@STANDARD
@given(case=set_options_requests())
def test_a_set_options_reads_the_same_sample(case: Case) -> None:
    ours = _both_codecs(case, SetOptionsRequest, _set_options_fields)
    if isinstance(ours, Refusal) and ours.longest in TOO_BIG:
        reject()
    assert ours == nix_set_options(case)


def _same_verdict(ours: Read | Refusal, theirs: Read | Refusal) -> None:
    assert type(ours) is type(theirs), (ours, theirs)
    if isinstance(ours, Refusal) and isinstance(theirs, Refusal):
        if words_compare(theirs.why):
            assert ours.why == theirs.why
        return
    assert ours == theirs


BASES = [
    f"{'a' * 32}-x",
    f"{'b' * 32}-y.drv",
    "",
    "x",
    "e" * 33,
    f"{'a' * 32}-",
    f"{'a' * 32}-a b",
    f"{'a' * 32}-\udcff",
    f"{'e' * 32}-x",
    f"/nix/store/{'a' * 32}-x",
]


@pytest.mark.parametrize("base", BASES)
def test_an_add_build_log_path_reads_the_same(base: str) -> None:
    """`AddBuildLog` reads a base name, `StorePath{readString(...)}` (`daemon.cc:1065`), before `startWork`."""
    if base_skips_the_dash(base):
        pytest.skip("the NIX-DEFECT of `check_base`: this Nix reads a hash with no `-` after it")
    case = Case(frame(enc(base)) + frame(0), V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        return (huggorm.StorePath(huggorm.read_string(source).decode(errors="surrogateescape")).to_string(),)

    theirs = nix(case, read, Numbers)
    ours = _both_codecs(case, AddBuildLogRequest, lambda r: (str(r.path),))
    _same_verdict(ours, theirs)


@pytest.mark.parametrize("path", [*STORE_PATHS, f"{DRV}/"])
@pytest.mark.parametrize("root", ["/tmp/r", "\udcff"])
def test_an_add_perm_root_reads_the_same(path: str, root: str) -> None:
    """`AddPermRoot` reads a store path, `Serialise<StorePath>`, then the root's path (`daemon.cc:743`)."""
    if skips_the_dash(path):
        pytest.skip("the NIX-DEFECT of `check_base`: this Nix reads a hash with no `-` after it")
    case = Case(frame(enc(path)) + frame(enc(root)), V38, frozenset())

    def read(source: Give | Numbers) -> tuple[object, ...]:
        store_path = STORE.parse_store_path(huggorm.read_string(source).decode(errors="surrogateescape"))
        return (STORE.print_store_path(store_path), huggorm.read_string(source))

    ours = _both_codecs(case, AddPermRootRequest, lambda r: (str(r.store_path), enc(r.gc_root)))
    theirs = nix(case, read, Numbers)
    if not path:
        # huggorm's `parse_store_path` refuses "" in its own words before Nix, whose 2.34 asserts on it.
        assert isinstance(ours, Refusal), ours
        assert isinstance(theirs, Refusal), theirs
        return
    _same_verdict(ours, theirs)
