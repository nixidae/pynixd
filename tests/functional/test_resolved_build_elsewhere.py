"""A resolved derivation that another store builds leaves its build trace in the local store (nixidae/nixidae#1719).

sg1, 2026-11-30: pynixd resolved `...-manifest.json.drv`, which has content-addressed inputs, and a builder built the
resolved derivation. pynixd registered the realisation under the original derivation only. Nix 2.35 resolves the
derivation itself and asks for the realisation of the resolved one (`outputs-query.cc`, `resolveDerivation`), so the
client's read failed with "cannot operate on output 'out' of the unbuilt derivation".
"""

from __future__ import annotations

import contextlib
import json
import re
import sys
from typing import TYPE_CHECKING, NoReturn

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server
from pynixd.config import PynixdSettings, ReverseAcceptorSettings, ReverseInitiatorSettings, StoreRankingSettings
from pynixd.exceptions import StoreUnreachable
from pynixd.store import local_store_for
from pynixd.store.local_daemon import LocalStore
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store.signing import PublicKey, SecretKey, realisation_fingerprint, verified
from tests._conftest.constants import SESSION_NIX_CONFIG
from tests._conftest.nix_config import for_ca_derivations, host_daemon_substituters
from tests._conftest.postgres import store_rows
from tests._conftest.reference_daemon import relayed_daemon
from tests.conftest import CLIENT_BIN, STORE_PREFIX, TEST_NIX, make_test_spec, rmtree_robust, run_subproc
from tests.functional.test_reverse_store import _keypair, _wait_for_builder

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd.nix_config import NixConfig
    from pynixd.store import Store

CA_NIX_CONFIG = for_ca_derivations(substituters=host_daemon_substituters())
ATTRS = ["ca.non_ca_depends_on_ca", "ca.depends_on_ca"]


async def _build_then_read(uri: str, attr: str, builder: str) -> None:
    """Build *attr* through *uri*, then read its output as ekn's `realise_string` does."""
    store = ["--store", uri]
    by_attr = ["--impure", "--file", str(TEST_NIX), attr]
    _, _, built, _ = await run_subproc(
        [str(CLIENT_BIN), "build", *store, *by_attr, "--no-link", "-L"], nix_config=CA_NIX_CONFIG, expected_retcode=0
    )
    built_there = re.search(rf"pynixd: building \S+ on {re.escape(builder)}\n", built)
    assert built_there, f"{builder} did not build it, so this proves nothing:\n{built}"
    rc, read, _, stdboth = await run_subproc(
        [str(CLIENT_BIN), "eval", *store, *by_attr, "--apply", "builtins.readFile", "--raw"],
        nix_config=CA_NIX_CONFIG,
        expected_retcode=None,
    )
    assert rc == 0, f"the read of a resolved build from another store failed:\n{stdboth}"
    assert read.startswith("dep-on-"), read


@pytest.mark.ca_derivations
@pytest.mark.parametrize("attr", ATTRS)
async def test_a_resolved_build_in_another_local_store_reads_back(tmp_path: Path, attr: str) -> None:
    local_path, builder_path = STORE_PREFIX / "resolved-local", STORE_PREFIX / "resolved-builder"
    rmtree_robust(local_path)
    rmtree_robust(builder_path)
    # No system for the local store, so the builder store builds every derivation.
    key, key_file = SecretKey.generate("pynixd-a"), tmp_path / "key"
    key_file.write_text(key.to_string())
    signing = SESSION_NIX_CONFIG.model_copy(update={"secret_key_files": [str(key_file)]})
    local = local_store_for(
        make_test_spec(store_id="local", store_path=local_path, nix_config=signing, no_probe=True, feature_matrix={})
    )
    builder = local_store_for(
        make_test_spec(store_id="builder", store_path=builder_path, nix_config=SESSION_NIX_CONFIG, no_probe=True)
    )
    socket = tmp_path / "pynixd.sock"
    try:
        async with Server(
            stores={StoreId("local"): local, StoreId("builder"): builder},
            unix_path=socket,
            ssh_port=None,
            http_port=None,
        ):
            await _build_then_read(f"unix://{socket}?root={local_path}", attr, "builder")
        await _each_entry_is_signed(local_path / "nix/var/nix/db/db.sqlite", key)
    finally:
        rmtree_robust(local_path)
        rmtree_robust(builder_path)


@pytest.mark.ca_derivations
async def test_a_store_that_gets_a_key_signs_the_entries_it_has(tmp_path: Path) -> None:
    """The paths with ``nix store sign``, which no entry gets anything from, and then the entries with the command."""
    local_path, builder_path = STORE_PREFIX / "later-local", STORE_PREFIX / "later-builder"
    rmtree_robust(local_path)
    rmtree_robust(builder_path)
    key, key_file = SecretKey.generate("pynixd-a"), tmp_path / "key"
    key_file.write_text(key.to_string())
    signing = SESSION_NIX_CONFIG.model_copy(update={"secret_key_files": [str(key_file)]})
    socket = tmp_path / "pynixd.sock"
    uri = f"unix://{socket}?root={local_path}"
    database = local_path / "nix/var/nix/db/db.sqlite"
    command = [sys.executable, "-m", "pynixd", "sign-build-trace", "--json", "--socket", str(socket)]

    @contextlib.asynccontextmanager
    async def serve(config: NixConfig) -> AsyncIterator[None]:
        local = make_test_spec(
            store_id="local", store_path=local_path, nix_config=config, no_probe=True, feature_matrix={}
        )
        builder = make_test_spec(
            store_id="builder", store_path=builder_path, nix_config=SESSION_NIX_CONFIG, no_probe=True
        )
        stores: dict[StoreId, Store] = {
            StoreId("local"): local_store_for(local),
            StoreId("builder"): local_store_for(builder),
        }
        async with Server(stores=stores, unix_path=socket, ssh_port=None, http_port=None):
            yield

    try:
        async with serve(SESSION_NIX_CONFIG):
            await _build_then_read(uri, ATTRS[0], "builder")
            rc, _, refused, _ = await run_subproc(command, expected_retcode=None)
            assert rc == 1 and "names no key" in refused
        async with serve(signing):
            sign = [str(CLIENT_BIN), "store", "sign", "--store", uri, "--all", "--key-file", str(key_file)]
            await run_subproc(sign, nix_config=CA_NIX_CONFIG)
            _, careful, _, _ = await run_subproc(command)
            assert json.loads(careful)["unproven"] > 0, "every derivation names its output, so this proves nothing"
            with pytest.raises(AssertionError):
                await _each_entry_is_signed(database, key)
            command.append("--unproven")
            _, first, _, _ = await run_subproc(command)
            _, second, _, _ = await run_subproc(command)
            await _each_entry_is_signed(database, key)
        counts = json.loads(first)
        assert counts["signed"] == json.loads(careful)["unproven"]
        every = counts["signed"] + counts["already_signed"]
        assert json.loads(second) == counts | {"signed": 0, "already_signed": every}
    finally:
        rmtree_robust(local_path)
        rmtree_robust(builder_path)


async def _each_entry_is_signed(database: Path, key: SecretKey) -> None:
    """Every build-trace entry in *database* has a signature of *key* in the shape of Nix 2.36."""
    query = "SELECT drvPath, outputName, outputPath, signatures FROM BuildTraceV3"
    rows = await anyio.to_thread.run_sync(store_rows, database, query)
    assert rows, "no entry, so this proves nothing"
    public = {key.name: PublicKey.parse(key.public_key_string())}
    for drv, name, out, signatures in rows:
        fingerprint = realisation_fingerprint(drv, name, StorePath(out).name)
        listed = [Signature(each) for each in (signatures or "").split()]
        assert verified(fingerprint.encode(), listed, public), (drv, name, out, signatures)


@contextlib.asynccontextmanager
async def _relay_with_a_builder(tmp_path: Path) -> AsyncIterator[str]:
    """The URI of a pynixd in front of a Nix daemon that requires signatures, and that builds nothing itself."""
    relay_path, builder_path = STORE_PREFIX / "relay-local", STORE_PREFIX / "relay-builder"
    rmtree_robust(relay_path)
    rmtree_robust(builder_path)
    signed = SESSION_NIX_CONFIG.model_copy(update={"require_sigs": True, "trusted_users": ["*"]})
    spec = make_test_spec(store_id="local", store_path=relay_path, nix_config=signed, no_probe=True, feature_matrix={})
    builder = local_store_for(
        make_test_spec(store_id="builder", store_path=builder_path, nix_config=SESSION_NIX_CONFIG, no_probe=True)
    )
    socket = tmp_path / "pynixd.sock"
    try:
        async with (
            relayed_daemon(spec) as relay,
            Server(
                stores={StoreId("local"): LocalStore(relay), StoreId("builder"): builder},
                unix_path=socket,
                ssh_port=None,
                http_port=None,
            ),
        ):
            yield f"unix://{socket}?root={relay_path}"
    finally:
        rmtree_robust(relay_path)
        rmtree_robust(builder_path)


@pytest.mark.ca_derivations
@pytest.mark.parametrize("attr", ATTRS)
async def test_a_build_elsewhere_reads_back_through_a_relay(tmp_path: Path, attr: str) -> None:
    """A Nix 2.36 daemon takes an entry from a client only with a signature it trusts (nixidae/nixidae#2504)."""
    async with _relay_with_a_builder(tmp_path) as uri:
        await _build_then_read(uri, attr, "builder")


@pytest.mark.ca_derivations
@pytest.mark.parametrize(
    "fault", [StoreUnreachable("no greeting"), RuntimeError("no socket"), TimeoutError()], ids=repr
)
async def test_a_record_that_fails_does_not_cost_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: Exception
) -> None:
    async def refused(_store: LocalStore) -> NoReturn:
        raise fault

    async with _relay_with_a_builder(tmp_path) as uri:
        # Not before: the start opens one too.
        monkeypatch.setattr(LocalStore, "open_hold", refused)
        by_attr = ["--impure", "--file", str(TEST_NIX), "ca.simple"]
        with anyio.fail_after(60):  # a build that waits for its store to answer waits for many minutes
            _, _, built, _ = await run_subproc(
                [str(CLIENT_BIN), "build", "--store", uri, *by_attr, "--no-link"],
                nix_config=CA_NIX_CONFIG,
                expected_retcode=None,
            )
    assert built.count("pynixd: building ") == 1, built
    assert "retrying" not in built, built


@pytest.mark.ca_derivations
@pytest.mark.parametrize("attr", ATTRS)
async def test_a_resolved_build_on_a_reverse_builder_reads_back(tmp_path: Path, attr: str) -> None:
    """sg1's shape: a pynixd builder that dialled in builds it in its own store."""
    builder_id = "resolved-reverse"
    local_path, builder_path = STORE_PREFIX / "resolved-controller", STORE_PREFIX / builder_id
    rmtree_robust(local_path)
    rmtree_robust(builder_path)
    builder_priv, builder_pub = _keypair(tmp_path, "builder")
    local = LocalEngineStore(
        make_test_spec(
            store_id="local",
            store_path=local_path,
            nix_config=SESSION_NIX_CONFIG,
            no_probe=True,
            feature_matrix={},
        )
    )
    controller_settings = PynixdSettings(
        ssh_port=None,
        unix_path=tmp_path / "controller.sock",
        reverse_acceptor=ReverseAcceptorSettings(
            enabled=True,
            host="127.0.0.1",
            port=0,
            host_key_path=_keypair(tmp_path, "controller")[0],
            authorized_builder_keys=[builder_pub],
        ),
        ranking=StoreRankingSettings(min_schedule_score=float("-inf")),
    )
    try:
        async with Server(stores={StoreId("local"): local}, settings=controller_settings) as controller:
            if controller.reverse_acceptor is None:
                pytest.fail("the reverse acceptor did not start")
            builder_local = LocalEngineStore(
                make_test_spec(
                    store_id="local",
                    store_path=builder_path,
                    nix_config=SESSION_NIX_CONFIG,
                    no_probe=True,
                )
            )
            builder_settings = PynixdSettings(
                ssh_port=None,
                unix_path=tmp_path / "builder.sock",
                reverse_acceptor=ReverseAcceptorSettings(enabled=False, authorized_builder_keys=None),
                reverse_initiator=ReverseInitiatorSettings(
                    enabled=True,
                    acceptor_host="127.0.0.1",
                    acceptor_port=controller.reverse_acceptor.get_port(),
                    store_id=builder_id,
                    systems=["x86_64-linux"],
                    system_features=["ca-derivations"],
                    server_host_key_paths=[builder_priv],
                    reconnect_min_delay=0.1,
                    reconnect_max_delay=1.0,
                ),
            )
            async with Server(stores={StoreId("local"): builder_local}, settings=builder_settings):
                await _wait_for_builder(controller, builder_id)
                uri = f"unix://{controller_settings.unix_path}?root={local_path}"
                await _build_then_read(uri, attr, builder_id)
    finally:
        rmtree_robust(local_path)
        rmtree_robust(builder_path)
