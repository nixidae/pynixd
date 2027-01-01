"""Unit tests for read-only QueryMissing planning goals."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from pynixd.goals.engine import GoalEngine
from pynixd.serde import (
    DerivedPath,
    DrvOutput as SerdeDrvOutput,
    IsValidPathResponse,
    LogNext,
    QueryMissingRequest,
    QueryRealisationRequest,
    QueryRealisationResponse,
    Realisation,
    StorePath,
)
from pynixd.serde.auth import Role
from pynixd.store.base import Store as RealStore
from pynixd.substitution_queue import SubstitutionAvailability
from pynixd_store.content_address import ContentAddress, Method
from pynixd_store.drv_parser import ChildMapNode, Derivation
from pynixd_store.store_path import DrvOutput
from tests._conftest.wire_answers import realisation_over_execute, valid_path_over_execute
from tests.substitution_fakes import ServesAsBackends

if TYPE_CHECKING:
    from pynixd.context import PynixdContext
    from pynixd_store.store_path import StorePath


class FakeLocalStore:
    features: frozenset[str] = frozenset()

    is_valid_path = valid_path_over_execute
    find_realisation = realisation_over_execute

    def __init__(
        self,
        valid_paths: set[str],
        derivations: dict[str, Derivation] | None = None,
        realisations: dict[str, str] | None = None,
    ) -> None:
        self.valid_paths = valid_paths
        self.derivations = derivations or {}
        # The path of each realised output, by output name. The digest in the
        # `DrvOutput` id comes from the derivation, so a test that states it
        # would state the hash of Nix, and the name is enough to find it.
        self.realisations = realisations or {}
        self.realisation_queries: list[str] = []

    async def execute(self, request: Any, **kwargs: Any) -> Any:
        del kwargs
        if isinstance(request, QueryRealisationRequest):
            key = str(request.drv_output)
            self.realisation_queries.append(key)
            path = self.realisations.get(key.rpartition("!")[2])
            if path is None:
                return QueryRealisationResponse(realisations=[])
            return QueryRealisationResponse(
                realisations=[Realisation(id=SerdeDrvOutput(key), out_path=StorePath(path=path))],
            )
        return IsValidPathResponse(valid=str(request.path) in self.valid_paths)

    output_hashes = RealStore.output_hashes

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        return self.derivations.get(str(drv_store_path))


class FakeSubstitutionQueue(ServesAsBackends):
    store_id = "fake-backend"
    priority = 1.0

    def __init__(
        self,
        substitutable: dict[str, SubstitutionAvailability],
        needs_address: dict[str, SubstitutionAvailability] | None = None,
    ) -> None:
        """*needs_address* holds what only a question with a content address finds: a cache of another store directory."""
        self.substitutable = substitutable
        self.needs_address = needs_address or {}
        self.queries: list[str] = []
        self.addresses: list[ContentAddress | None] = []

    async def can_substitute(
        self, path: StorePath, stores: object = None, *, ca: ContentAddress | None = None
    ) -> SubstitutionAvailability:
        self.queries.append(str(path))
        self.addresses.append(ca)
        if ca is not None and str(path) in self.needs_address:
            return self.needs_address[str(path)]
        return self.substitutable.get(str(path), SubstitutionAvailability.unavailable())

    async def find_realisation(self, key: Any, drv_path: Any, *, by_path: bool) -> None:
        """As one of pynixd's backends, this fake holds no realisation."""
        del key, drv_path, by_path


class BlockingSubstitutionQueue(ServesAsBackends):
    store_id = "fake-backend"
    priority = 1.0

    def __init__(self, blocked_path: str, releasing_path: str) -> None:
        self.blocked_path = blocked_path
        self.releasing_path = releasing_path
        self.releasing_path_queried = anyio.Event()
        self.queries: list[str] = []

    async def find_realisation(self, key: Any, drv_path: Any, *, by_path: bool) -> None:
        """As one of pynixd's backends, this fake holds no realisation."""
        del key, drv_path, by_path

    async def can_substitute(
        self, path: StorePath, stores: object = None, *, ca: ContentAddress | None = None
    ) -> SubstitutionAvailability:
        path_str = str(path)
        self.queries.append(path_str)
        if path_str == self.releasing_path:
            self.releasing_path_queried.set()
        if path_str == self.blocked_path:
            await self.releasing_path_queried.wait()
        return SubstitutionAvailability.unavailable()


def _derived_path_set(path: str) -> set[DerivedPath]:
    derived_path: Any = DerivedPath(path)
    return cast("set[DerivedPath]", {derived_path})


def _derived_paths(paths: set[str]) -> set[DerivedPath]:
    derived_paths: set[Any] = set()
    for path in paths:
        derived_path: Any = DerivedPath(path)
        derived_paths.add(derived_path)
    return cast("set[DerivedPath]", derived_paths)


def _derivation(output_path: str, *, is_dynamic: bool = False) -> Derivation:
    return Derivation(
        outputs=[DrvOutput(output_name="out", path=output_path, hash_algo="", hash_value="")],
        is_dynamic=is_dynamic,
    )


@pytest.mark.anyio
async def test_query_missing_reports_substitutable_opaque_path() -> None:
    path = "/nix/store/00000000000000000000000000000000-example"
    substitution_queue = FakeSubstitutionQueue(
        {
            path: SubstitutionAvailability(
                available=True,
                nar_size=123,
                download_size=123,
            )
        }
    )
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(valid_paths=set()),
            scheduler=SimpleNamespace(substitution_queue=substitution_queue),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(path))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_substitute} == {path}
    assert not response.unknown
    assert response.nar_size == 123
    assert response.download_size == 123
    assert substitution_queue.queries == [path]


@pytest.mark.anyio
async def test_query_missing_reports_unknown_when_no_substituter_has_path() -> None:
    path = "/nix/store/00000000000000000000000000000000-example"
    substitution_queue = FakeSubstitutionQueue({})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(valid_paths=set()),
            scheduler=SimpleNamespace(substitution_queue=substitution_queue),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(path))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.unknown} == {path}
    assert not response.will_substitute
    assert response.nar_size == 0
    assert response.download_size == 0


@pytest.mark.anyio
async def test_query_missing_skips_valid_derivation_output() -> None:
    drv_path = "/nix/store/11111111111111111111111111111111-example.drv"
    out_path = "/nix/store/22222222222222222222222222222222-example"
    substitution_queue = FakeSubstitutionQueue({})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(
                valid_paths={out_path},
                derivations={drv_path: _derivation(out_path)},
            ),
            scheduler=SimpleNamespace(substitution_queue=substitution_queue),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert not response.will_build
    assert not response.will_substitute
    assert not response.unknown
    assert not substitution_queue.queries


@pytest.mark.anyio
async def test_query_missing_reports_substitutable_derivation_output() -> None:
    drv_path = "/nix/store/11111111111111111111111111111111-example.drv"
    out_path = "/nix/store/22222222222222222222222222222222-example"
    substitution_queue = FakeSubstitutionQueue(
        {
            out_path: SubstitutionAvailability(available=True, nar_size=42, download_size=42),
        }
    )
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(
                valid_paths=set(),
                derivations={drv_path: _derivation(out_path)},
            ),
            scheduler=SimpleNamespace(substitution_queue=substitution_queue),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_substitute} == {out_path}
    assert not response.will_build
    assert not response.unknown
    assert response.nar_size == 42


@pytest.mark.anyio
async def test_a_fixed_output_is_asked_for_with_its_content_address() -> None:
    """`checkOutput` (`misc.cc:157`) asks with the derivation's address, which a cache of another store directory
    needs. The opaque step after it (`misc.cc:284`) asks with none, so Nix plans the output as unknown."""
    drv_path = "/nix/store/11111111111111111111111111111111-fixed.drv"
    out_path = "/nix/store/22222222222222222222222222222222-fixed"
    digest = "ab" * 32
    substitution_queue = FakeSubstitutionQueue(
        {}, needs_address={out_path: SubstitutionAvailability(available=True, nar_size=7, download_size=7)}
    )
    fixed = Derivation(outputs=[DrvOutput(output_name="out", path=out_path, hash_algo="sha256", hash_value=digest)])
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(valid_paths=set(), derivations={drv_path: fixed}),
            scheduler=SimpleNamespace(substitution_queue=substitution_queue),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert not response.will_build
    assert {str(path) for path in response.unknown} == {out_path}
    assert substitution_queue.addresses == [ContentAddress(Method.FLAT, "sha256", bytes.fromhex(digest)), None]


@pytest.mark.anyio
async def test_query_missing_reports_will_build_for_missing_derivation_output() -> None:
    drv_path = "/nix/store/11111111111111111111111111111111-example.drv"
    out_path = "/nix/store/22222222222222222222222222222222-example"
    substitution_queue = FakeSubstitutionQueue({})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(
                valid_paths=set(),
                derivations={drv_path: _derivation(out_path)},
            ),
            scheduler=SimpleNamespace(substitution_queue=substitution_queue),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_build} == {drv_path}
    assert not response.will_substitute
    assert not response.unknown


@pytest.mark.anyio
async def test_query_missing_reports_will_build_for_dynamic_derivation() -> None:
    """Its output is invalid and no substituter has it, so it builds, as any other would."""
    drv_path = "/nix/store/11111111111111111111111111111111-example.drv"
    out_path = "/nix/store/22222222222222222222222222222222-example"
    substitution_queue = FakeSubstitutionQueue({})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(
                valid_paths=set(),
                derivations={drv_path: _derivation(out_path, is_dynamic=True)},
            ),
            scheduler=SimpleNamespace(substitution_queue=substitution_queue),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_build} == {drv_path}


def _content_addressed(output_name: str = "out") -> Derivation:
    """A derivation whose output takes its path from the build.

    The path is empty, which is what a floating content-addressed output, a
    deferred output and an impure output all look like in the `.drv` file.
    """
    return Derivation(outputs=[DrvOutput(output_name=output_name, path="", hash_algo="", hash_value="")])


def _content_addressed_outputs(*output_names: str) -> Derivation:
    """A content-addressed derivation that has more than one output."""
    return Derivation(
        outputs=[DrvOutput(output_name=name, path="", hash_algo="", hash_value="") for name in output_names]
    )


@pytest.mark.anyio
async def test_a_realised_content_addressed_output_is_in_no_bucket() -> None:
    """`nix-daemon` answers an empty `willBuild` for a derivation it built.

    `Store::queryMissing` reads `queryPartialDerivationOutputMap`, and that
    map answers from the realisation when the derivation names no path.
    pynixd read the derivation alone, so a second `nix build` of a
    content-addressed derivation asked for a build. `tests/parity/` recorded
    the difference. Issue nixidae/nixidae#214.
    """
    drv_path = "/nix/store/11111111111111111111111111111111-example.drv"
    out_path = "/nix/store/22222222222222222222222222222222-example"
    store = FakeLocalStore(
        valid_paths={out_path},
        derivations={drv_path: _content_addressed()},
        realisations={"out": out_path},
    )
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(local_store=store, scheduler=SimpleNamespace(substitution_queue=FakeSubstitutionQueue({}))),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert not response.will_build
    assert not response.will_substitute
    assert not response.unknown
    assert len(store.realisation_queries) == 1
    assert store.realisation_queries[0].endswith("!out")


@pytest.mark.anyio
async def test_a_content_addressed_output_with_no_realisation_gets_built() -> None:
    """That is `knownOutputPaths = false` at `misc.cc:219` of Nix."""
    drv_path = "/nix/store/11111111111111111111111111111111-example.drv"
    store = FakeLocalStore(valid_paths=set(), derivations={drv_path: _content_addressed()})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(local_store=store, scheduler=SimpleNamespace(substitution_queue=FakeSubstitutionQueue({}))),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_build} == {drv_path}


@pytest.mark.anyio
async def test_a_realisation_that_names_a_deleted_path_gets_built() -> None:
    """A realisation stays after a garbage collection removes the path.

    So the path that the realisation names is checked as well, exactly as
    `misc.cc:222` checks it.
    """
    drv_path = "/nix/store/11111111111111111111111111111111-example.drv"
    out_path = "/nix/store/22222222222222222222222222222222-example"
    store = FakeLocalStore(
        valid_paths=set(),
        derivations={drv_path: _content_addressed()},
        realisations={"out": out_path},
    )
    substitution_queue = FakeSubstitutionQueue({})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(local_store=store, scheduler=SimpleNamespace(substitution_queue=substitution_queue)),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_build} == {drv_path}
    assert substitution_queue.queries == [out_path]


@pytest.mark.anyio
@pytest.mark.parametrize("wanted", ["not-an-output"])
async def test_a_request_that_names_no_output_plans_nothing(wanted: str) -> None:
    """**This test stands for `build.sh:98`.**

    The line asserts that `nix build` fails for
    `multiple-outputs-a.drv^not-an-output`. The build fails either way, so the
    suite passed while the plan was wrong, and `streams build` is what found it.
    `build.sh:102` sends `^` with no output; the client of Nix 2.34.8 and 2.35.2
    refuses it before it connects, and the daemon refuses `drv!` in
    `OutputsSpec::parse` (`test_nix_golden_outputs_spec.py`).

    `Store::queryMissing` reads `bfd.outputs` only to decide whether an output
    path is invalid, at `misc.cc:222`. A name that the derivation does not
    carry matches nothing, so `invalid` stays empty and the walk returns at
    `misc.cc:225` with an empty answer.

    pynixd read the empty selection as "no output path is known" and answered
    `willBuild`. The client then asked for the path of that derivation and
    tried to build it, so it sent four operations where it sends three to
    `nix-daemon`. Issue #26.
    """
    drv_path = "/nix/store/11111111111111111111111111111111-multiple-outputs-a.drv"
    first = "/nix/store/22222222222222222222222222222222-a-first"
    second = "/nix/store/33333333333333333333333333333333-a-second"
    store = FakeLocalStore(
        valid_paths={first, second},
        derivations={
            drv_path: Derivation(
                outputs=[
                    DrvOutput(output_name="first", path=first, hash_algo="", hash_value=""),
                    DrvOutput(output_name="second", path=second, hash_algo="", hash_value=""),
                ]
            )
        },
    )
    substitution_queue = FakeSubstitutionQueue({})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(local_store=store, scheduler=SimpleNamespace(substitution_queue=substitution_queue)),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!{wanted}"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert not response.will_build
    assert not response.will_substitute
    assert not response.unknown
    assert not substitution_queue.queries


@pytest.mark.anyio
async def test_a_sibling_output_with_no_realisation_does_not_force_a_build() -> None:
    """pynixd reads the wanted outputs, and Nix reads every output.

    **This test stands for a difference of the wire, and not for a line of the
    suite.** `ca:build` passes on both sides. `streams build` records the
    difference: `QueryMissing` of `nix-daemon` names `rootCA.drv` in
    `will_build` seven times, and pynixd names it in none of them. Issue #26.

    `rootCA` of `ca/content-addressed.nix` has the outputs `out`, `dev` and
    `foo`, and `dev` and `foo` are symbolic links to `$out`. A client that
    builds `rootCA^out` realises `out` alone, because `DerivationGoal` of Nix
    holds one `wantedOutput` and maps that one output back to the original
    derivation, at `derivation-goal.cc:228-236`.

    `queryMissing` of Nix then decides `knownOutputPaths` from every output,
    at `misc.cc:217-225`, so an unrealised `dev` makes it announce a build of
    a derivation whose `out` is already there. Measured against 2.34.8 with no
    daemon: `nix build rootCA^out --dry-run` names the derivation, and it
    names nothing after `rootCA^*` registers `dev` and `foo`.
    `Lillecarl/nix#312` reports that, and `NIX-DEVIATION` does not apply
    because Nix is wrong here.

    pynixd reads the wanted outputs through `selected_output_paths`, so it
    asks for the realisation of `out` alone and puts the derivation in no
    bucket. `docs/notes/querymissing.md` holds the measurement.
    """
    drv_path = "/nix/store/11111111111111111111111111111111-rootCA.drv"
    out_path = "/nix/store/22222222222222222222222222222222-rootCA"
    store = FakeLocalStore(
        valid_paths={out_path},
        derivations={drv_path: _content_addressed_outputs("out", "dev", "foo")},
        realisations={"out": out_path},
    )
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(local_store=store, scheduler=SimpleNamespace(substitution_queue=FakeSubstitutionQueue({}))),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert not response.will_build
    assert not response.will_substitute
    assert not response.unknown
    # The whole difference is here: `dev` and `foo` are never asked about.
    assert [query.rpartition("!")[2] for query in store.realisation_queries] == ["out"]


@pytest.mark.anyio
async def test_an_input_addressed_output_asks_for_no_realisation() -> None:
    """The derivation names the path, so the store answers nothing new."""
    drv_path = "/nix/store/11111111111111111111111111111111-example.drv"
    out_path = "/nix/store/22222222222222222222222222222222-example"
    store = FakeLocalStore(valid_paths={out_path}, derivations={drv_path: _derivation(out_path)})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(local_store=store, scheduler=SimpleNamespace(substitution_queue=FakeSubstitutionQueue({}))),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{drv_path}!out"))

    await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert store.realisation_queries == []


@pytest.mark.anyio
async def test_query_missing_classifies_roots_in_parallel() -> None:
    blocked_path = "/nix/store/00000000000000000000000000000000-blocked"
    releasing_path = "/nix/store/11111111111111111111111111111111-releasing"
    substitution_queue = BlockingSubstitutionQueue(blocked_path, releasing_path)
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(valid_paths=set()),
            scheduler=SimpleNamespace(substitution_queue=substitution_queue),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_paths({blocked_path, releasing_path}))

    with anyio.fail_after(1):
        response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.unknown} == {blocked_path, releasing_path}
    assert set(substitution_queue.queries) == {blocked_path, releasing_path}


@pytest.mark.anyio
async def test_query_missing_walks_the_input_derivations() -> None:
    """`mustBuildDrv` at `misc.cc:139` enqueues each input of what it builds.

    `nix build` prints "these N derivations will be built" from this answer.
    pynixd classified the derived paths of the request alone, so the list held
    the top derivation and none of the inputs under it.

    The chain is `top` -> `middle` -> `bottom`, and no output is valid, so
    every one of the three must build.
    """
    top = "/nix/store/11111111111111111111111111111111-top.drv"
    middle = "/nix/store/22222222222222222222222222222222-middle.drv"
    bottom = "/nix/store/33333333333333333333333333333333-bottom.drv"

    def _with_input(output: str, input_drv: str | None) -> Derivation:
        return Derivation(
            outputs=[DrvOutput(output_name="out", path=output, hash_algo="", hash_value="")],
            input_drvs={input_drv: ["out"]} if input_drv else {},  # type: ignore[dict-item]  # a plain str key: the test passes the path text
        )

    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=FakeLocalStore(
                valid_paths=set(),
                derivations={
                    top: _with_input("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-top", middle),
                    middle: _with_input("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-middle", bottom),
                    bottom: _with_input("/nix/store/cccccccccccccccccccccccccccccccc-bottom", None),
                },
            ),
            scheduler=SimpleNamespace(substitution_queue=FakeSubstitutionQueue({})),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{top}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_build} == {top, middle, bottom}
    assert not response.unknown


@pytest.mark.anyio
async def test_query_missing_reads_a_shared_input_once() -> None:
    """`doPath` keeps a `done` set of derived paths, at `misc.cc:188`.

    Two derivations that share one input give the same derived path twice, and
    the walk must read the derivation of that input once.
    """
    left = "/nix/store/11111111111111111111111111111111-left.drv"
    right = "/nix/store/22222222222222222222222222222222-right.drv"
    shared = "/nix/store/33333333333333333333333333333333-shared.drv"

    def _with_input(output: str, input_drv: str | None) -> Derivation:
        return Derivation(
            outputs=[DrvOutput(output_name="out", path=output, hash_algo="", hash_value="")],
            input_drvs={input_drv: ["out"]} if input_drv else {},  # type: ignore[dict-item]  # a plain str key: the test passes the path text
        )

    store = FakeLocalStore(
        valid_paths=set(),
        derivations={
            left: _with_input("/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-left", shared),
            right: _with_input("/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-right", shared),
            shared: _with_input("/nix/store/cccccccccccccccccccccccccccccccc-shared", None),
        },
    )
    reads: list[str] = []
    original = store.read_derivation

    async def _counting(drv_store_path: StorePath | str) -> Derivation | None:
        reads.append(str(drv_store_path))
        return await original(drv_store_path)

    store.read_derivation = _counting  # type: ignore[method-assign]  # a fake, for the count alone

    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=store,
            scheduler=SimpleNamespace(substitution_queue=FakeSubstitutionQueue({})),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_paths({f"{left}!out", f"{right}!out"}))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_build} == {left, right, shared}
    assert reads.count(shared) == 1


@pytest.mark.anyio
async def test_a_dynamic_input_gets_a_warning_and_no_bucket() -> None:
    """`doPath` at `misc.cc:196` warns for one and puts it nowhere.

    `mustBuildDrv` enqueues each input of a derivation that must be built, and
    `enqueueDerivedPaths` walks the tree of a dynamic one. Each level that
    names an output becomes a derived path whose derivation path is itself a
    derived path, and `doPath` refuses that shape.
    """
    top = "/nix/store/11111111111111111111111111111111-top.drv"
    producer = "/nix/store/22222222222222222222222222222222-producer.drv.drv"
    parsed = Derivation(
        outputs=[DrvOutput(output_name="out", path="", hash_algo="", hash_value="")],
        dynamic_input_drvs={producer: ChildMapNode(children={"out": ChildMapNode(outputs=["out"])})},  # type: ignore[dict-item]  # a plain str key: the test passes the path text
    )
    store = FakeLocalStore(valid_paths=set(), derivations={top: parsed})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=store,
            scheduler=SimpleNamespace(substitution_queue=FakeSubstitutionQueue({})),
        ),
    )
    request = QueryMissingRequest(derived_paths=_derived_path_set(f"{top}!out"))

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(request)

    assert {str(path) for path in response.will_build} == {top}
    assert not response.unknown
    # `LogNext` is the only message with a `text`, and the length below
    # keeps the assertion exact: a message of another kind would not fall
    # out of the list quietly.
    assert len(response.logs.messages) == 1
    assert [message.text for message in response.logs.messages if isinstance(message, LogNext)] == [
        f"warning: Ignoring dynamic derivation {producer}^out while querying missing paths; not yet implemented\n",
    ]


async def test_a_plan_warns_of_an_export_graph_that_is_no_object() -> None:
    """`structured-attrs.sh:112`: the build goes on, and the client reads why its graph is not there."""
    top = "/nix/store/11111111111111111111111111111111-top.drv"
    parsed = Derivation(
        outputs=[DrvOutput(output_name="out", path="", hash_algo="", hash_value="")],
        env={"__json": '{"exportReferencesGraph":["foo","bar"]}'},
    )
    store = FakeLocalStore(valid_paths=set(), derivations={top: parsed})
    ctx = cast(
        "PynixdContext",
        SimpleNamespace(
            local_store=store,
            scheduler=SimpleNamespace(substitution_queue=FakeSubstitutionQueue({})),
        ),
    )

    response = await GoalEngine(ctx, Role.ADMIN).query_missing(
        QueryMissingRequest(derived_paths=_derived_path_set(f"{top}!out"))
    )

    assert {str(path) for path in response.will_build} == {top}
    assert [message.text for message in response.logs.messages if isinstance(message, LogNext)] == [
        "warning: 'exportReferencesGraph' in structured attrs is not a JSON object, ignoring\n"
    ]
