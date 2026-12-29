"""A build with terms runs where they hold, or nowhere (``docs/design/build-terms.md``)."""

from __future__ import annotations

import pytest

from nix_daemon_protocol.constants import PROTOCOL_VERSION
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.io import BytesReader, BytesWriter
from pynixd.build_queue import BuildQueue
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.serde import BuildDerivationRequest, BuildResultStatus
from pynixd.store.probe import advertised_matrix
from pynixd.store.scheduled import ScheduledStore
from pynixd.system_features import derivation_features, effective_required_features, terms_of
from pynixd.terms import LEAST_MEMORY, Terms, TermsError, read_terms
from pynixd_store.builder.capabilities import MEMORY_LIMIT_FEATURE
from tests._conftest.execution import answering, fake_executor, request
from tests._conftest.placement import FakeStore

X86 = "x86_64-linux"
TERMS = Terms(memory=2 * LEAST_MEMORY)


def with_terms(plain: BuildDerivationRequest, terms: Terms = TERMS) -> BuildWithTermsRequest:
    return BuildWithTermsRequest(
        drv_path=plain.drv_path, derivation=plain.derivation, build_mode=plain.build_mode, terms=terms.to_text()
    )


async def test_the_terms_cross_the_wire_after_the_build() -> None:
    sent = with_terms(request("x", outputs={"out": "/nix/store/" + "0" * 32 + "-x"}))
    writer = BytesWriter("test")
    await sent.to_writer(WriteContext(writer=writer, version=PROTOCOL_VERSION))
    data = writer.get_bytes()

    assert int.from_bytes(data[:8], "little") == 120
    reader = BytesReader(data[8:], "test")
    assert await BuildWithTermsRequest.from_reader(ReadContext(reader=reader, version=PROTOCOL_VERSION)) == sent
    assert reader.tell() == len(data) - 8


def test_a_copy_keeps_the_terms() -> None:
    """The handler and the goals copy requests."""
    assert terms_of(with_terms(request("x")).model_copy(update={"build_mode": 1})) == TERMS


def test_the_terms_ask_for_a_feature_that_the_derivation_does_not_show() -> None:
    asked = with_terms(request("x"))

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


@pytest.mark.parametrize("named", [False, True])
async def test_a_daemon_that_does_not_name_the_operation_never_reads_it(named: bool) -> None:
    """The settings can give a Nix daemon the feature by hand."""
    store = FakeStore(StoreId("far"))
    store.conn.features = {BuildWithTermsRequest.name} if named else set()
    store.conn.answer = answering(BuildResultStatus.PERMANENT_FAILURE)
    queue = BuildQueue()
    build_id, _ = await queue.enqueue(with_terms(request("x")))
    build = queue.by_id[build_id]
    build.assigned_store_id = store.store_id

    await fake_executor(queue, {store.store_id: store}).run(build, store)

    assert any(isinstance(call, BuildWithTermsRequest) for call in store.conn.calls) is named
    assert not any(type(call) is BuildDerivationRequest for call in store.conn.calls)
    assert (store.store_id in build.store_failures) is not named
