"""An untrusted client's build-trace entry needs a signature by a trusted key (nixidae/security#62).

RegisterDrvOutput (op 42) says which path a derivation made, and a later build of that derivation takes the path.
Nix 2.36 asks for the signature (``local-store.cc:671``), and 2.34 and 2.35 do not.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server
from pynixd.exceptions import BackendError, PynixdError
from pynixd.signer import Signer
from pynixd.store import local_store_for
from pynixd_store.signing import SecretKey, hash_keyed_realisation_fingerprint, realisation_fingerprint
from tests._conftest.nix_config import for_ca_derivations
from tests._conftest.reference_daemon import daemon_client
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional._delta import client

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd.store.external_unix import ExternalUnixStore

HASH = "sha256:" + "1" * 64
DRV = StorePath("/nix/store/00000000000000000000000000000001-victim.drv")
KEY = SecretKey.generate("trusted-1")
STRANGER = SecretKey.generate("trusted-1")
"""Another key that claims the trusted one's name."""
REFUSED = "lacks a signature by a trusted key"


@asynccontextmanager
async def _peer(
    tmp_path: Path, *, trusted: bool, require_sigs: bool = True
) -> AsyncIterator[tuple[ExternalUnixStore, StorePath]]:
    """A client of a pynixd with `ca-derivations` that trusts `KEY`, and a valid path to claim as an output."""
    root = tmp_path / "store"
    config = for_ca_derivations(substituters=()).model_copy(
        update={
            "trusted_users": ["*"] if trusted else ["root"],
            "trusted_public_keys": [KEY.public_key_string()],
            "require_sigs": require_sigs,
        }
    )
    store = local_store_for(make_test_spec(store_id="local", store_path=root, no_probe=True, nix_config=config))
    socket = tmp_path / "pynixd.sock"
    text = tmp_path / "forged"
    text.write_text("forged\n")
    async with (
        Server(stores={StoreId("local"): store}, unix_path=socket, ssh_port=None, http_port=None),
        client(socket, root) as peer,
    ):
        _rc, added, _err, _both = await run_subproc(
            [str(NIX_BIN), "store", "add", "--store", f"unix://{socket}?root={root}", str(text)]
        )
        yield peer, StorePath(added.strip())


def _entry(
    peer: ExternalUnixStore, out: StorePath, key: SecretKey | None, *, signed_out: StorePath | None = None
) -> Realisation:
    """An entry for `out`, signed over *signed_out* in the shape that the two peers agreed on."""
    name = (signed_out or out).name
    if FEATURE_REALISATION_WITH_PATH in peer.features:
        fingerprint = realisation_fingerprint(DRV.name, "out", name)
    else:
        fingerprint = hash_keyed_realisation_fingerprint(HASH, "out", name)
    signatures = [] if key is None else [Signature(key.sign_fingerprint(fingerprint))]
    return Realisation(id=DrvOutput(f"{HASH}!out"), out_path=out, signatures=signatures)


@pytest.mark.parametrize("key", [None, STRANGER], ids=["unsigned", "stranger"])
async def test_an_untrusted_client_may_not_name_an_output(tmp_path: Path, key: SecretKey | None) -> None:
    async with _peer(tmp_path, trusted=False) as (peer, out):
        with pytest.raises(PynixdError, match=REFUSED):
            await peer.register_drv_output(_entry(peer, out, key), DRV)
        # The refusal is no protocol error: the session takes the next entry.
        await peer.register_drv_output(_entry(peer, out, KEY), DRV)


async def test_a_trusted_signature_covers_its_own_path_only(tmp_path: Path) -> None:
    async with _peer(tmp_path, trusted=False) as (peer, out):
        entry = _entry(peer, out, KEY, signed_out=StorePath(f"/nix/store/{'2' * 32}-honest"))
        with pytest.raises(PynixdError, match=REFUSED):
            await peer.register_drv_output(entry, DRV)


async def test_a_trusted_client_names_one_unsigned(tmp_path: Path) -> None:
    async with _peer(tmp_path, trusted=True) as (peer, out):
        await peer.register_drv_output(_entry(peer, out, None), DRV)


async def test_a_store_without_require_sigs_asks_for_none(tmp_path: Path) -> None:
    async with _peer(tmp_path, trusted=False, require_sigs=False) as (peer, out):
        await peer.register_drv_output(_entry(peer, out, None), DRV)


async def test_a_relay_signs_its_own_entries_alone(tmp_path: Path) -> None:
    """Nix 2.36 asks a trusted client for the signature too: pynixd's own entry has one that the daemon trusts for one
    connection, and what a substituter says has none (nixidae/nixidae#2504)."""
    config = for_ca_derivations(substituters=(), require_sigs=True).model_copy(update={"trusted_users": ["*"]})
    spec = make_test_spec(store_id="local", store_path=tmp_path / "store", no_probe=True, nix_config=config)
    async with daemon_client(spec) as relay:
        out = StorePath(await relay.add_text_to_store("made", b"made elsewhere\n", set()))
        own, heard = DrvOutput(f"{HASH}!out"), DrvOutput(f"{HASH}!dev")
        with pytest.raises(BackendError, match=REFUSED):
            await relay.register_drv_output(Realisation(id=heard, out_path=out), DRV)
        await relay.register_drv_output(Realisation(id=own, out_path=out), DRV, check_sigs=False)
        found = await relay.find_realisation(own, DRV, by_path=True)
        assert found is not None and found.out_path == out
        # The same key on a connection of the pool: the daemon does not know it there.
        signature = Signature(relay._own_key.sign_fingerprint(realisation_fingerprint(DRV.name, "dev", out.name)))
        with pytest.raises(BackendError, match=REFUSED):
            await relay.register_drv_output(Realisation(id=heard, out_path=out, signatures=[signature]), DRV)
        assert await relay.find_realisation(heard, DRV, by_path=True) is None


async def test_a_nix_daemon_takes_what_pynixd_signs_for_its_builders(tmp_path: Path) -> None:
    """Who trusts the key of a pynixd takes the entry of a build on one of its builders, as Nix 2.36 checks it."""
    config = for_ca_derivations(substituters=(), require_sigs=True).model_copy(
        update={"trusted_users": ["*"], "trusted_public_keys": [KEY.public_key_string()]}
    )
    key = tmp_path / "key"
    key.write_text(KEY.to_string())

    async def key_files() -> list[str]:
        return [str(key)]

    spec = make_test_spec(store_id="local", store_path=tmp_path / "store", no_probe=True, nix_config=config)
    async with daemon_client(spec) as daemon:
        out = StorePath(await daemon.add_text_to_store("made", b"made elsewhere\n", set()))
        unsigned = Realisation(id=DrvOutput(f"{HASH}!out"), out_path=out)
        with pytest.raises(BackendError, match=REFUSED):
            await daemon.register_drv_output(unsigned, DRV)
        [signed] = await Signer(cast("Any", daemon), key_files, sign_added_paths=False).sign_built([unsigned], DRV)
        await daemon.register_drv_output(signed, DRV)
        found = await daemon.find_realisation(unsigned.id, DRV, by_path=True)
        assert found is not None and found.out_path == out
