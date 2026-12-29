"""A build with terms runs where they hold, or nowhere (``docs/design/build-terms.md``)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from nix_daemon_protocol.build_resources import BuildResources
from nix_daemon_protocol.constants import PROTOCOL_VERSION
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.io import BytesReader, BytesWriter
from pynixd.allocator import CoreChoice, choose_cores
from pynixd.build_queue import BuildQueue
from pynixd.config import ExternalUnixStoreSpec, PynixdSettings
from pynixd.context import PynixdContext
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.execution import fewer_cores_on_a_daemon, killed_for_memory, machine_fault, outgrew
from pynixd.goals.engine import GoalEngine
from pynixd.serde import BuildDerivationRequest, BuildDerivationResponse, BuildResult, BuildResultStatus
from pynixd.serde.auth import Role
from pynixd.store import ExternalUnixStore
from pynixd.store.probe import advertised_matrix
from pynixd.store.scheduled import ScheduledStore
from pynixd.system_features import derivation_features, effective_required_features, terms_of, with_terms
from pynixd.terms import LEAST_MEMORY, NO_TERMS, Terms, TermsError, read_terms
from pynixd_store.builder.capabilities import MEMORY_LIMIT_FEATURE
from pynixd_store.builder.local import memory_limit_message
from pynixd_store.memory_model import MemoryModel
from tests._conftest.execution import answering, fake_executor, request
from tests._conftest.placement import FakeStore

X86 = "x86_64-linux"
TERMS = Terms(memory=2 * LEAST_MEMORY)


async def test_the_terms_cross_the_wire_after_the_build() -> None:
    sent = with_terms(request("x", outputs={"out": "/nix/store/" + "0" * 32 + "-x"}), TERMS)
    writer = BytesWriter("test")
    await sent.to_writer(WriteContext(writer=writer, version=PROTOCOL_VERSION))
    data = writer.get_bytes()

    assert int.from_bytes(data[:8], "little") == 120
    reader = BytesReader(data[8:], "test")
    assert await BuildWithTermsRequest.from_reader(ReadContext(reader=reader, version=PROTOCOL_VERSION)) == sent
    assert reader.tell() == len(data) - 8


def test_a_copy_keeps_the_terms() -> None:
    """The handler and the goals copy requests."""
    assert terms_of(with_terms(request("x"), TERMS).model_copy(update={"build_mode": 1})) == TERMS


def test_the_terms_ask_for_a_feature_that_the_derivation_does_not_show() -> None:
    asked = with_terms(request("x"), TERMS)

    assert effective_required_features(asked) == {MEMORY_LIMIT_FEATURE}
    assert derivation_features(asked.derivation) == set()
    assert effective_required_features(request("x")) == set()


@pytest.mark.parametrize(
    ("text", "said"),
    [
        ('{"memory": 1}', "memory: "),
        ('{"memory": "134217728"}', "memory: "),
        ('{"secret-name": "secret-value"}', "secret-name: "),
        ("[]", "the terms: "),
        ("no JSON", "the terms: "),
    ],
)
def test_terms_that_nobody_can_read_name_the_key_and_no_value(text: str, said: str) -> None:
    with pytest.raises(TermsError, match=said) as failed:
        read_terms(text)
    assert "secret-value" not in str(failed.value)
    assert "134217728" not in str(failed.value)


@pytest.mark.parametrize("named", [False, True])
def test_an_older_pynixd_in_front_of_a_builder_offers_no_terms(named: bool) -> None:
    """It repeats the features of its builders, and does not know the operation."""
    features = {f"feature_matrix:{X86}", f"feature_matrix:{X86}:kvm", f"feature_matrix:{X86}:{MEMORY_LIMIT_FEATURE}"}
    matrix = advertised_matrix(features | ({BuildWithTermsRequest.name} if named else set()))

    assert matrix == {X86: {"kvm", MEMORY_LIMIT_FEATURE} if named else {"kvm"}}


def test_a_store_with_no_matrix_takes_a_label_and_no_term() -> None:
    class NoMatrix:
        mandatory_features = frozenset[str]()
        reserved_for = None
        _feature_matrix = None

    takes = ScheduledStore.supports_derivation
    assert takes(NoMatrix(), X86, {"big-parallel"})  # type: ignore[arg-type]  # the attributes that it reads
    assert not takes(NoMatrix(), X86, {MEMORY_LIMIT_FEATURE})  # type: ignore[arg-type]  # as above


def test_no_store_retries_a_build_that_met_its_own_limit() -> None:
    """Each store has the same limit. The front has the answer alone, and reads faults of a machine in its words."""
    result = BuildResult(
        status=int(BuildResultStatus.PERMANENT_FAILURE),
        error_msg=memory_limit_message(request("x").drv_path, 100 << 20, 1),
        resources=BuildResources(measured=1, source="cgroup", cores=1, oom_kills=1),
    )
    answer = BuildDerivationResponse(result=result)

    assert machine_fault(result) is None
    assert not killed_for_memory(answer)
    assert fewer_cores_on_a_daemon(answer, 4) is None


@pytest.mark.parametrize("terms", [NO_TERMS, TERMS])
async def test_two_limits_make_two_goals_of_one_build(terms: Terms) -> None:
    """Else the limits of the last one win for both, and the first reads nothing about it."""
    ctx = PynixdContext(settings=PynixdSettings(), _stores={})
    engine = GoalEngine(ctx, Role.ADMIN)
    plain = request("x")

    first = await engine.get_build_derivation_goal(with_terms(plain, terms))
    assert await engine.get_build_derivation_goal(with_terms(plain, terms)) is first
    assert await engine.get_build_derivation_goal(with_terms(plain, Terms(memory=LEAST_MEMORY))) is not first


MODEL = MemoryModel(base_bytes=1 << 30, per_core_bytes=1 << 30)


@pytest.mark.parametrize(
    ("room", "limit", "cores", "peak"),
    [
        (64 << 30, None, None, 9 << 30),
        (64 << 30, 5 << 30, 4, 5 << 30),
        (3 << 30, 5 << 30, 2, 3 << 30),
        (None, 5 << 30, 4, 5 << 30),
        (64 << 30, 1 << 30, 1, 1 << 30),
    ],
)
def test_the_limit_is_the_room_of_the_build(room: int | None, limit: int | None, cores: int | None, peak: int) -> None:
    assert choose_cores(MODEL, room, 8, None, None, limit) == CoreChoice(cores, peak)


@pytest.mark.parametrize("named", [False, True])
async def test_a_daemon_that_does_not_name_the_operation_never_reads_it(named: bool) -> None:
    """The settings can give a Nix daemon the feature by hand."""
    store = FakeStore(StoreId("far"))
    store.conn.features = {BuildWithTermsRequest.name} if named else set()
    store.conn.answer = answering(BuildResultStatus.PERMANENT_FAILURE)
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(with_terms(request("x"), TERMS))
    build = queue.by_id[build_id]
    build.assigned_store_id = store.store_id

    await fake_executor(queue, {store.store_id: store}).run(build, store)

    assert any(isinstance(call, BuildWithTermsRequest) for call in store.conn.calls) is named
    assert not any(type(call) is BuildDerivationRequest for call in store.conn.calls)
    assert (store.store_id in build.store_failures) is not named


@pytest.mark.parametrize(("limit", "wants", "leaves"), [(None, 14 << 30, True), (8 << 30, 8 << 30, False)])
async def test_a_build_that_the_machine_killed_wants_no_more_than_its_limit(
    limit: int | None, wants: int, leaves: bool
) -> None:
    """Else it leaves a machine that could hold it, and fails when there is no other."""
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(with_terms(request("x"), Terms(memory=limit)))
    build = queue.by_id[build_id]
    killed = BuildDerivationResponse(result=BuildResult(resources=BuildResources(peak_memory_bytes=7 << 30)))
    monitor = cast("Any", SimpleNamespace(most_room_bytes=10 << 30))

    build.was_killed_for_room(7 << 30)

    assert build.needs_room_bytes == wants
    assert outgrew(killed, monitor, limit) is leaves


@pytest.mark.parametrize("offers", [True, False])
def test_the_settings_of_a_store_do_not_hide_its_memory_limit(offers: bool) -> None:
    """`systems` in the settings replaces what the store says of itself, and nobody can know this feature for it."""
    spec = ExternalUnixStoreSpec(
        store_id=StoreId("far"), socket_path=Path("/s"), systems={X86}, system_features={"big", MEMORY_LIMIT_FEATURE}
    )
    store = ExternalUnixStore(spec)
    named = {BuildWithTermsRequest.name, f"feature_matrix:{X86}:{MEMORY_LIMIT_FEATURE}"} if offers else set()

    store._on_connection_created(cast("Any", SimpleNamespace(version=0, nix_version="", features=named)))  # noqa: SLF001 -- what a handshake does

    assert store.supports_derivation(X86, {"big"})
    assert store.supports_derivation(X86, {MEMORY_LIMIT_FEATURE}) is offers
