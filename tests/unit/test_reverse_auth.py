"""Both ends of the reverse path name each other: the acceptor pins builders, a builder pins controllers.

The builder dials and then serves SSH, so whoever answers its dial logs in
as the controller and gets a trusted session. `controller_keys` (or a join
ticket's key) limits that to the controllers named. nixidae/security#59.
Without either, the first controller key is recorded. nixidae/nixidae#1811.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import asyncssh
import pytest

from pynixd.config import ReverseInitiatorSettings
from pynixd.reverse_client import FirstUse, _ReverseSSHServer, controller_pins
from pynixd.reverse_server import _known_hosts_matcher
from pynixd.ssh_auth import load_pinned_keys

if TYPE_CHECKING:
    from pathlib import Path


def _key() -> asyncssh.SSHKey:
    return asyncssh.import_public_key(asyncssh.generate_private_key("ssh-ed25519").export_public_key())


def _keypair() -> tuple[asyncssh.SSHKey, asyncssh.SSHKey]:
    """Two distinct objects over one key: identity never matches for free."""
    public_bytes = asyncssh.generate_private_key("ssh-ed25519").export_public_key()
    return asyncssh.import_public_key(public_bytes), asyncssh.import_public_key(public_bytes)


def test_an_unpinned_builder_admits_a_controller_its_record_does_not_name(tmp_path: Path) -> None:
    unnamed = FirstUse(tmp_path / "known_hosts", "controller.example", 2235, None)
    assert _ReverseSSHServer(None, unnamed).validate_public_key("controller", _key()) is True


def test_an_unpinned_builder_admits_only_the_recorded_controller(tmp_path: Path) -> None:
    presented, recorded = _keypair()
    named = FirstUse(tmp_path / "known_hosts", "controller.example", 2235, [recorded])
    assert _ReverseSSHServer(None, named).validate_public_key("controller", presented) is True
    assert _ReverseSSHServer(None, named).validate_public_key("controller", _key()) is False


def test_a_pinned_builder_serves_the_pinned_controller() -> None:
    presented, pinned = _keypair()
    assert _ReverseSSHServer([_key(), pinned]).validate_public_key("controller", presented) is True


def test_a_pinned_builder_refuses_any_other_controller() -> None:
    assert _ReverseSSHServer([_key()]).validate_public_key("controller", _key()) is False


def test_controller_keys_are_the_pins(tmp_path: Path) -> None:
    key = asyncssh.generate_private_key("ssh-ed25519")
    key.write_public_key(tmp_path / "controller.pub")
    settings = ReverseInitiatorSettings(controller_keys=[tmp_path / "controller.pub"])
    assert controller_pins(settings, None) == [asyncssh.import_public_key(key.export_public_key())]


def test_a_tickets_key_replaces_controller_keys(tmp_path: Path) -> None:
    asyncssh.generate_private_key("ssh-ed25519").write_public_key(tmp_path / "controller.pub")
    ticket = asyncssh.generate_private_key("ssh-ed25519").export_public_key().decode()
    settings = ReverseInitiatorSettings(controller_keys=[tmp_path / "controller.pub"])
    assert controller_pins(settings, ticket) == [asyncssh.import_public_key(ticket)]


def test_no_controller_keys_pins_nothing() -> None:
    assert controller_pins(ReverseInitiatorSettings(), None) is None


def test_a_missing_controller_key_file_fails_the_dial(tmp_path: Path) -> None:
    with pytest.raises(OSError):
        controller_pins(ReverseInitiatorSettings(controller_keys=[tmp_path / "absent.pub"]), None)


def test_acceptor_trusts_the_pinned_builder_key() -> None:
    presented, pinned = _keypair()
    assert presented is not pinned
    trusted, _, _ = _known_hosts_matcher([pinned])("builder", "10.0.0.2", 2235)
    assert presented in trusted


def test_acceptor_trusts_no_other_builder_key() -> None:
    trusted, _, _ = _known_hosts_matcher([_key()])("builder", "10.0.0.2", 2235)
    assert _key() not in trusted


def test_pinned_keys_load_from_files(tmp_path: Path) -> None:
    """Several keys per file, several files: the union, in order."""
    first = asyncssh.generate_private_key("ssh-ed25519")
    second = asyncssh.generate_private_key("ssh-ed25519")
    one = tmp_path / "one.pub"
    two = tmp_path / "two.pub"
    first.write_public_key(one)
    second.write_public_key(two)

    assert load_pinned_keys([one, two]) == [
        asyncssh.import_public_key(first.export_public_key()),
        asyncssh.import_public_key(second.export_public_key()),
    ]


def test_missing_pin_file_raises(tmp_path: Path) -> None:
    """An unreadable pin fails, never an open setup."""
    with pytest.raises(OSError):
        load_pinned_keys([tmp_path / "absent.pub"])
