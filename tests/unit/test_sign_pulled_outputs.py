"""pynixd signs the outputs it pulls from a builder with its own `secret-key-files`.

A client of sg1's pynixd builds there and copies the outputs back. Nix copies
a hook build's outputs unsigned (`build-remote.cc:432`), so every output an
sg1 node or a GX10 built reached the client with no signature, and the copy
failed: "lacks a signature by a trusted key". pynixd's own sandbox builds
were signed, so only the builds it placed elsewhere failed.
"""

from __future__ import annotations

import base64
import contextlib
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import nacl.signing
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from nix_daemon_protocol.signature import Signature
from pynixd.build_job import CENTRAL_SECONDS
from pynixd.build_queue import BuildQueue
from pynixd.daemon_extensions.sign_path_info import SignPathInfoRequest, SignPathInfoResponse
from pynixd.handlers._import import sign_admins_paths
from pynixd.provisioning.kubernetes import BuildPodWatch
from pynixd.serde import (
    BuildDerivationResponse,
    BuildResult,
    BuildResultStatus,
    ContentAddress,
    NARHash,
    StorePath,
    Time,
    UnkeyedValidPathInfo,
    ValidPathInfo,
)
from pynixd.serde.auth import Role
from pynixd.session import NO_SESSION, Session, current, entered
from pynixd.signer import Signer
from pynixd.store.build_pods import PodAttempt, PodTimes
from pynixd_store.signing import PublicKey, check_signatures
from tests._conftest.execution import FakeLocal, FakeSandbox, Streamed, fake_executor, queued
from tests._conftest.placement import FakeStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable
    from pathlib import Path

    from nix_daemon_protocol.logs import LogMessage
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.connection import ClientConn, Connection
    from pynixd.serde.context import RequestContext
    from pynixd.signer import SigningDaemon
    from pynixd.store.build_pods import BuildPodStore

OUTPUT = "/nix/store/00000000000000000000000000000001-out"
BUILDER = StoreId("sg1-n1")
PODS = StoreId("pods")


async def _collect(store: FakeStore, stores: dict[StoreId, FakeStore]) -> FakeSandbox:
    queue = BuildQueue()
    build = await queued(queue, outputs={"out": OUTPUT})
    sandbox = FakeSandbox()
    executor = fake_executor(queue, stores, here=sandbox, stream=Streamed())
    await executor.keep_outputs(
        build,
        BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.BUILT)),
        charged=store,
        source=store.store_id,
    )
    return sandbox


class TestTheExecutor:
    @pytest.mark.anyio
    async def test_signs_the_outputs_of_a_configured_builder(self) -> None:
        store = FakeStore(BUILDER)

        sandbox = await _collect(store, {BUILDER: store})

        assert sandbox.signed == [{StorePath(OUTPUT)}]

    @pytest.mark.anyio
    async def test_signs_nothing_a_client_s_own_builder_built(self) -> None:
        """A client could name any builder, and get any content signed with pynixd's key."""
        store = FakeStore(BUILDER, session_only=True)

        sandbox = await _collect(store, {BUILDER: store})

        assert sandbox.signed == []

    @pytest.mark.anyio
    async def test_signs_nothing_the_local_builder_built(self) -> None:
        local = FakeStore(LOCAL_STORE_ID)

        sandbox = await _collect(local, {LOCAL_STORE_ID: local})

        assert sandbox.signed == []


class _PodStore:
    """A build pod store whose pod registers at once: a builder central pulls the outputs from."""

    store_id = StoreId("pods")
    spec = SimpleNamespace(pod_cores=1, cpu_share=1.0, pod_memory_bytes=None, farm=None)

    async def pick_template(self) -> str:
        return "template"

    @contextlib.asynccontextmanager
    async def attempt(self, *_args: object, **_kwargs: object) -> AsyncIterator[PodAttempt]:
        pod = FakeStore(StoreId("pods/pynixd-build-0"))

        async def built(_request: WireRequest) -> BuildDerivationResponse:
            return BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.BUILT))

        pod.conn.answer = built
        yield PodAttempt("pynixd-build-0", cast("Any", pod), BuildPodWatch("pynixd"), PodTimes(asked=0.0))


class _Holding(FakeLocal):
    """The local store, which holds every path a pod added."""

    async def query_valid_paths(
        self, paths: Iterable[StorePath], *, substitute: bool = False, logs: ClientConn | None = None
    ) -> set[StorePath]:
        del substitute, logs
        return set(paths)


@pytest.mark.anyio
async def test_the_executor_signs_the_outputs_of_a_build_pod() -> None:
    """sg1, 2026-11-28: a vivarium database built in a pod reached the nodes unsigned, and no node took it."""
    queue = BuildQueue()
    build = await queued(queue, outputs={"out": OUTPUT})
    sandbox = FakeSandbox()
    executor = fake_executor(queue, {}, local=_Holding(), here=sandbox, stream=Streamed())

    await executor.build_in_pod(build, cast("BuildPodStore", _PodStore()), FakeStore(PODS))

    assert sandbox.signed == [{StorePath(OUTPUT)}]


@pytest.mark.anyio
async def test_the_client_reads_the_pods_seconds_before_the_build_completes(monkeypatch: pytest.MonkeyPatch) -> None:
    """sg1, 2026-12-04: central posted the line after completing the build, so no client log held it."""
    queue = BuildQueue()
    build = await queued(queue, outputs={"out": OUTPUT})
    executor = fake_executor(queue, {}, local=_Holding(), here=FakeSandbox(), stream=Streamed())
    posted: list[tuple[str, bool]] = []
    post = build.post_log_and_fanout

    async def recording(msg: LogMessage) -> None:
        posted.append((getattr(msg, "text", ""), build.answer.done()))
        await post(msg)

    monkeypatch.setattr(build, "post_log_and_fanout", recording)

    await executor.build_in_pod(build, cast("BuildPodStore", _PodStore()), FakeStore(PODS))

    seconds = [done for text, done in posted if text.startswith(CENTRAL_SECONDS)]
    assert seconds == [False], posted


def _key(tmp_path: Path, name: str) -> tuple[Path, PublicKey]:
    signing = nacl.signing.SigningKey.generate()
    raw = bytes(signing) + bytes(signing.verify_key)
    file = tmp_path / name
    file.write_text(f"{name}:{base64.b64encode(raw).decode()}\n")
    public = PublicKey.parse(f"{name}:{base64.b64encode(bytes(signing.verify_key)).decode()}")
    return file, public


def _info(path: str) -> ValidPathInfo:
    return ValidPathInfo(
        path=StorePath(path=path),
        info=UnkeyedValidPathInfo(
            deriver=StorePath(path=""),
            nar_hash=NARHash("0" * 64),
            references=set(),
            registration_time=Time(0),
            nar_size=1,
            ultimate=False,
            sigs=set(),
            ca=ContentAddress(""),
        ),
    )


class _Store:
    """A store that answers from a dict and records signatures, and the instance `Signer` over it."""

    def __init__(self, key_files: Iterable[Path], valid: Iterable[str], *, daemon: SigningDaemon | None = None) -> None:
        self.infos = {path: _info(path) for path in valid}
        self.added: dict[str, set[Signature]] = {}
        self.read_under: list[Session] = []
        files = tuple(str(file) for file in key_files)

        async def key_files_() -> tuple[str, ...]:
            return files

        self.store = Signer(self, key_files_, sign_added_paths=True, daemon=daemon)

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None:
        self.read_under.append(current())
        found = self.infos.get(str(path))
        if found is None:
            return None
        info = found.model_copy(deep=True)
        info.info.sigs = set(self.added.get(str(path), set()))
        return info

    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None:
        self.added.setdefault(str(path), set()).update(sigs)

    def vouched(self, path: str, keys: dict[str, PublicKey]) -> int:
        info = self.infos[path].model_copy(deep=True)
        info.info.sigs = self.added.get(path, set())
        return check_signatures(info, keys, "/nix/store")


class TestSignPulled:
    @pytest.mark.anyio
    async def test_signs_each_output_with_each_secret_key(self, tmp_path: Path) -> None:
        (file_a, public_a), (file_b, public_b) = _key(tmp_path, "pynixd-a"), _key(tmp_path, "pynixd-b")
        store = _Store([file_a, file_b], [OUTPUT])

        await store.store.sign_pulled([StorePath(OUTPUT)])

        assert store.vouched(OUTPUT, {"pynixd-a": public_a}) == 1
        assert store.vouched(OUTPUT, {"pynixd-a": public_a, "pynixd-b": public_b}) == 2

    @pytest.mark.anyio
    async def test_signs_nothing_without_a_secret_key(self, tmp_path: Path) -> None:
        store = _Store([], [OUTPUT])

        await store.store.sign_pulled([StorePath(OUTPUT)])

        assert store.added == {}

    @pytest.mark.anyio
    async def test_refuses_an_output_the_pull_left_invalid(self, tmp_path: Path) -> None:
        file, _public = _key(tmp_path, "pynixd-a")
        store = _Store([file], [])

        with pytest.raises(Exception, match="is not valid, so pynixd cannot sign it"):
            await store.store.sign_pulled([StorePath(OUTPUT)])

    @pytest.mark.anyio
    async def test_fails_on_a_key_file_it_cannot_read(self, tmp_path: Path) -> None:
        """As a local build fails on one (`Store::signPathInfo`)."""
        store = _Store([tmp_path / "missing"], [OUTPUT])

        with pytest.raises(FileNotFoundError):
            await store.store.sign_pulled([StorePath(OUTPUT)])


@pytest.mark.anyio
async def test_the_signer_reads_a_path_s_info_outside_the_client_s_session(tmp_path: Path) -> None:
    """Its lookup is pynixd's own: the client neither sees its log lines nor configures it, as the engine read was."""
    file, _public = _key(tmp_path, "pynixd-a")
    store = _Store([file], [OUTPUT])

    with entered(Session()):
        await store.store.sign_added({OUTPUT: None})
        await store.store.sign_info(_info(OUTPUT), None)

    assert store.read_under == [NO_SESSION] * 3


class TestSignAdded:
    """`sign_added_paths`: what an admin adds, signed by its content (review of nixidae/nixidae#1009's case)."""

    @staticmethod
    def _store(tmp_path: Path, *, on: bool = True) -> tuple[_Store, PublicKey]:
        file, public = _key(tmp_path, "pynixd-a")
        store = _Store([file], [OUTPUT])
        store.store.sign_added_paths = on
        return store, public

    @pytest.mark.anyio
    async def test_signs_a_path_whose_stored_content_is_what_the_admin_sent(self, tmp_path: Path) -> None:
        store, public = self._store(tmp_path)

        await store.store.sign_added({OUTPUT: store.infos[OUTPUT].info})

        assert store.vouched(OUTPUT, {"pynixd-a": public}) == 1

    @pytest.mark.anyio
    async def test_leaves_other_content_under_the_same_path_unsigned(self, tmp_path: Path) -> None:
        """An admin's copy of a path that is already valid is skipped unread: the store holds someone else's NAR."""
        store, _public = self._store(tmp_path)

        other = store.infos[OUTPUT].info.model_copy(update={"nar_hash": NARHash("1" * 64)})

        await store.store.sign_added({OUTPUT: other})

        assert store.added == {}

    @pytest.mark.anyio
    async def test_leaves_other_references_under_the_same_path_unsigned(self, tmp_path: Path) -> None:
        """The signature covers the references too: same NAR, other references, another claim."""
        store, _public = self._store(tmp_path)
        other = store.infos[OUTPUT].info.model_copy(
            update={"references": {StorePath("/nix/store/00000000000000000000000000000002-other")}}
        )

        await store.store.sign_added({OUTPUT: other})

        assert store.added == {}

    @pytest.mark.anyio
    async def test_signs_nothing_with_the_setting_off(self, tmp_path: Path) -> None:
        store, _public = self._store(tmp_path, on=False)

        await store.store.sign_added({OUTPUT: None})

        assert store.added == {}

    @pytest.mark.anyio
    @pytest.mark.parametrize(("role", "signed"), [(Role.ADMIN, True), (Role.USER, False)])
    async def test_signs_for_an_admin_alone(self, tmp_path: Path, role: Role, signed: bool) -> None:
        store, _public = self._store(tmp_path)
        ctx = cast("RequestContext", SimpleNamespace(role=role, proxy=SimpleNamespace(ctx=_Instance(store.store))))

        assert await sign_admins_paths(ctx, {OUTPUT: None}) is signed

        assert bool(store.added) is signed

    @pytest.mark.anyio
    async def test_an_instance_with_no_signer_signs_nothing(self) -> None:
        """A local store that is a daemon alone: the instance has no `Signer`, as no store of it signed before."""
        ctx = cast("RequestContext", SimpleNamespace(role=Role.ADMIN, proxy=SimpleNamespace(ctx=_Instance(None))))

        assert await sign_admins_paths(ctx, {OUTPUT: None}) is False


class _Instance:
    def __init__(self, signer: Signer | None) -> None:
        self.signer = signer


class _Daemon:
    """A daemon that signs AddToStore with its own keys: records the request and the connection."""

    def __init__(self) -> None:
        self.asked: list[tuple[SignPathInfoRequest, object]] = []

    async def op_sign_path_info(
        self, request: SignPathInfoRequest, suppress_last: bool = False, conn: Connection | None = None
    ) -> SignPathInfoResponse:
        del suppress_last
        self.asked.append((request, conn))
        signed = request.info.model_copy(deep=True)
        signed.info.sigs = {Signature("daemon:sig")}
        return SignPathInfoResponse(info=signed)


class TestSignInfo:
    """AddToStore (op 7): the daemon signs when there is one, else the instance's keys (nixidae/nixidae#1742)."""

    @pytest.mark.anyio
    async def test_signs_with_the_instance_keys_without_a_daemon(self, tmp_path: Path) -> None:
        file, public = _key(tmp_path, "pynixd-a")
        store = _Store([file], [OUTPUT])

        signed = await store.store.sign_info(_info(OUTPUT), None)

        assert check_signatures(signed, {"pynixd-a": public}, "/nix/store") == 1

    @pytest.mark.anyio
    async def test_the_daemon_signs_on_the_connection_the_add_held(self, tmp_path: Path) -> None:
        file, _public = _key(tmp_path, "pynixd-a")
        daemon = _Daemon()
        store = _Store([file], [OUTPUT], daemon=daemon)
        conn = cast("Connection", object())

        signed = await store.store.sign_info(_info(OUTPUT), conn)

        assert signed.info.sigs == {Signature("daemon:sig")}
        assert [held for _request, held in daemon.asked] == [conn]
        assert store.added == {}
