"""Feature probe: send BuildDerivationRequest with requiredSystemFeatures
directly to a store, constructing derivations entirely in-memory.

No .drv files on disk needed — the daemon uses the wire-provided BasicDerivation.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.store import SSHSubprocessStore
from pynixd.system_features import PROBE_SYSTEMS
from tests._conftest.nix_config import for_ca_derivations, host_daemon_substituters
from tests._conftest.reference_daemon import daemon_client
from tests.conftest import (
    STORE_PREFIX,
    make_test_spec,
    rmtree_robust,
)

log = structlog.get_logger(__name__)

FEATURE_NIX_CONFIG = for_ca_derivations(
    substituters=host_daemon_substituters(),
)


async def test_feature_probe_in_memory() -> None:
    store_path = STORE_PREFIX / "feature-probe"
    rmtree_robust(store_path)
    spec = make_test_spec(store_id="feature-probe", store_path=store_path, nix_config=FEATURE_NIX_CONFIG, probe=True)
    async with daemon_client(spec) as store:
        await store.probe()

        fm = store.feature_matrix
        assert fm, "feature_matrix should not be empty after probe"
        assert "x86_64-linux" in fm
        assert "big-parallel" in fm["x86_64-linux"]
        assert "ca-derivations" in fm["x86_64-linux"]
        assert "nixos-test" in fm["x86_64-linux"]
        assert "apple-virt" not in fm.get("x86_64-linux", set())
        assert "uid-range" not in fm.get("x86_64-linux", set())
        assert store.asked_systems == PROBE_SYSTEMS


async def test_a_daemon_unprobed_reads_its_experimental_features_from_nix_conf() -> None:
    """A store adds `ca-derivations` when the experimental feature is on (`store-api.cc:397`).

    `nix config show` prints `system-features` without it, so the matrix of a daemon pynixd does not probe needs it
    added, or an unresolved CA build finds no store.
    """
    store_path = STORE_PREFIX / "feature-config"
    rmtree_robust(store_path)
    spec = make_test_spec(store_id="feature-config", store_path=store_path, nix_config=FEATURE_NIX_CONFIG)
    async with daemon_client(spec) as store:
        assert "ca-derivations" in store.feature_matrix["x86_64-linux"]
        assert store.asked_systems == frozenset()


@pytest.mark.nixbuild
@pytest.mark.skip(reason="requires nixbuild.net; pass -m nixbuild to run")
async def test_feature_probe_nixbuild_net() -> None:
    store = SSHSubprocessStore(
        SSHSubprocessStoreSpec(
            host="eu.nixbuild.net",
            store_id=StoreId("nixbuild-net"),
            username="lillecarl",
            client_keys=[Path("~/.ssh/id_ed25519")],
            # This test asks a real remote for its features and it needs a
            # personal account there, so it never runs on a machine that has
            # no such account. `accept-any` keeps it running where it does run, and
            # a person who wants the check writes their own file here.
            known_hosts="accept-any",
        ),
    )

    await store.probe()

    fm = store.feature_matrix
    assert fm, "feature_matrix should not be empty after probe"
    assert "x86_64-linux" in fm
    assert "benchmark" in fm["x86_64-linux"]
    assert "big-parallel" in fm["x86_64-linux"]
    assert "nixos-test" in fm["x86_64-linux"]
