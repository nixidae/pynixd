"""Functional test for pynixd extension delegation between servers."""

from __future__ import annotations

from pathlib import Path

import structlog

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest
from pynixd import Server, wire
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.serde import QueryAllValidPathsRequest
from pynixd.store import SSHSubprocessStore
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store.store_path import StorePath
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import relayed_daemon
from tests._conftest.ssh_keys import SESSION_SSH_KEYS
from tests.conftest import (
    NIX_BIN,
    STORE_PREFIX,
    make_test_spec,
    rmtree_robust,
    run_subproc,
)

log = structlog.get_logger(__name__)


async def test_extension_delegation(tmp_path: Path) -> None:
    """Test that pynixd can delegate extension OPs to other pynixd instances.

    Store operations triggered:
    - QueryAllValidPaths: Queries all valid paths
    - QueryPathInfo: Queries path info
    - QueryPathInfos (op 50, Determinate Nix's): Queries path infos
    """

    # 0. Setup SSH keys and stores
    key = str(SESSION_SSH_KEYS / "id_user")

    store_b_path = STORE_PREFIX / "extension-delegation-store-b"
    rmtree_robust(store_b_path)
    store_b_path.mkdir(parents=True, exist_ok=True)
    store_b = LocalEngineStore(
        make_test_spec(
            store_id="b-local",
            store_path=store_b_path,
            no_probe=True,
            # `nix store add-path` below writes SQLite, whatever the lane.
            postgres=None,
        ),
    )

    # Add a path to store B
    added = tmp_path / "added"
    added.write_text("a path only store B holds\n")
    cmd = [
        str(NIX_BIN),
        "store",
        "add-path",
        "--store",
        str(store_b_path),
        str(added),
    ]
    rc, stdout, _stderr, _ = await run_subproc(cmd)
    assert rc == 0
    path = StorePath(stdout.strip())

    # 1. Start Server B (Builder)
    async with Server(
        stores={StoreId("local"): store_b},
        ssh_port=0,
    ) as server_b:
        port_b = server_b.port
        log.info("server_b_started", port=port_b)

        # 2. Start Server A (Proxy)
        # It has server_b as a store.
        store_a_b = SSHSubprocessStore(
            SSHSubprocessStoreSpec(
                store_id=StoreId("builder-b"),
                host="127.0.0.1",
                port=port_b,
                username=server_b.username,
                client_keys=[key],
                # The builder is a server this test just started on the
                # loopback interface, so there is no host key to pin and
                # nothing in the path to substitute an output.
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
            ),
        )

        # Server A's local store relays to a plain Nix daemon: no database, no extensions. Not the daemon at `/`,
        # which is pynixd itself on a host that runs it (#1750).
        spec_a = make_test_spec(
            store_id="a-local",
            store_path=tmp_path / "store-a",
            no_probe=True,
            nix_config=for_test_store(substituters=()),
        )
        async with relayed_daemon(spec_a) as relay_a:
            store_a = relay_a.to_store("a-local")
            unix_path_a = tmp_path / "server-a.sock"

            async with Server(
                stores={StoreId("local"): store_a, StoreId("builder-b"): store_a_b},
                ssh_port=0,
                unix_path=unix_path_a,
            ) as server_a:
                log.info("server_a_started", port=server_a.port, unix=unix_path_a)

                # Trigger feature detection
                await store_a_b.execute(QueryAllValidPathsRequest())

                log.info("server_b_features", features=store_a_b.features)
                assert wire.FEATURE_QUERY_PATH_INFOS in store_a_b.features

                # Now try to execute QueryPathInfos on store_a_b
                req = QueryPathInfosRequest(paths={path})
                resp = await store_a_b.execute(req)

                assert any(str(info.path) == str(path) for info in resp.infos)
                log.info("query_path_infos_success", path=path)

                # 3. Verify feature gating: store_a (a plain Nix daemon) does not name
                # `queryPathInfos`, so the executor decomposes locally into N QueryPathInfo calls.
                # store_a_b (SSH to pynixd) names it, so it sends a single op 50.
                assert wire.FEATURE_QUERY_PATH_INFOS not in store_a.features
                assert wire.FEATURE_QUERY_PATH_INFOS in store_a_b.features
                log.info("feature_gating_verified")
