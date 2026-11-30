"""`ValidPathInfo.to_narinfo`, read back by `parse_nar_info` as Nix reads a narinfo. All tests are pure — no I/O.

Every value is one Nix reads: a real hash, a signature of 64 bytes, a content address Nix renders. How a narinfo Nix
refuses is read is in `test_narinfo_as_nix_reads_it.py`.
"""

from __future__ import annotations

import base64

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.wire_time import Time
from pynixd.serde import StorePath, ValidPathInfo
from pynixd_store.nar_info import parse_nar_info
from pynixd_store.utils import nix32_encode

NAR_HASH = "sha256:" + "ab" * 32
SIGS = {f"key{n}:{base64.b64encode(bytes([n]) * 64).decode()}" for n in (1, 2)}
CA = f"fixed:r:sha256:{nix32_encode(bytes(range(32)))}"


def path(value: str) -> StorePath:
    return StorePath(path=value)


def info(
    *,
    store_path: str,
    nar_hash: str,
    nar_size: int,
    references: set[str] | None = None,
    deriver: str | None = None,
    sigs: set[str] | None = None,
    ca: str = "",
) -> ValidPathInfo:
    return ValidPathInfo(
        path=path(store_path),
        info=UnkeyedValidPathInfo(
            deriver=path(deriver) if deriver else None,
            nar_hash=NARHash(hash=nar_hash.removeprefix("sha256:")),
            references={path(ref) for ref in references or set()},
            registration_time=Time(ts=0),
            nar_size=nar_size,
            ultimate=False,
            sigs={Signature(**Signature.from_str(sig)) for sig in sigs or set()},
            ca=ContentAddress(value=ca),
        ),
    )


def round_trip(vpi: ValidPathInfo) -> ValidPathInfo:
    return parse_nar_info(vpi.to_narinfo(), "/nix/store", "t.narinfo").path_info()


class TestNarinfoRoundtrip:
    def test_minimal(self) -> None:
        vpi = info(store_path="/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-foo", nar_hash=NAR_HASH, nar_size=42)
        parsed = round_trip(vpi)
        assert parsed.path == vpi.path
        assert parsed.info.nar_hash == vpi.info.nar_hash
        assert parsed.info.nar_size == vpi.info.nar_size
        assert parsed.info.references == set()
        assert parsed.info.deriver is None
        assert parsed.info.sigs == set()
        assert parsed.info.ca == ""

    def test_full_roundtrip(self) -> None:
        vpi = info(
            store_path="/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-foo",
            deriver="/nix/store/cccccccccccccccccccccccccccccccc-bar.drv",
            nar_hash=NAR_HASH,
            references={
                "/nix/store/dddddddddddddddddddddddddddddddd-bar",
                "/nix/store/ffffffffffffffffffffffffffffffff-baz",
            },
            nar_size=999,
            sigs=SIGS,
            ca=CA,
        )
        parsed = round_trip(vpi)
        assert parsed.path == vpi.path
        assert parsed.info.deriver == vpi.info.deriver
        assert parsed.info.nar_hash == vpi.info.nar_hash
        assert parsed.info.references == vpi.info.references
        assert parsed.info.nar_size == vpi.info.nar_size
        assert parsed.info.sigs == vpi.info.sigs
        assert parsed.info.ca == vpi.info.ca

    def test_nar_hash_without_prefix(self) -> None:
        """to_narinfo should add sha256: prefix if missing."""
        vpi = info(store_path="/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-foo", nar_hash="abc123", nar_size=50)
        assert "sha256:abc123" in vpi.to_narinfo()
