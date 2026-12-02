"""The acceptor keeps its key across restarts: an unpinned builder records it on first use. nixidae/nixidae#1811."""

from __future__ import annotations

from typing import TYPE_CHECKING

from pynixd.config import ReverseAcceptorSettings
from pynixd.reverse_server import client_key

if TYPE_CHECKING:
    from pathlib import Path


def test_the_acceptor_keeps_its_key_by_default() -> None:
    assert ReverseAcceptorSettings(authorized_builder_keys=None).host_key_path is not None


def test_a_restarted_acceptor_presents_the_same_key(tmp_path: Path) -> None:
    settings = ReverseAcceptorSettings(authorized_builder_keys=None, host_key_path=tmp_path / "state" / "key")
    first = client_key(settings)
    assert client_key(settings).export_public_key() == first.export_public_key()


def test_only_the_owner_reads_the_acceptors_key(tmp_path: Path) -> None:
    path = tmp_path / "key"
    client_key(ReverseAcceptorSettings(authorized_builder_keys=None, host_key_path=path))
    assert path.stat().st_mode & 0o777 == 0o600
