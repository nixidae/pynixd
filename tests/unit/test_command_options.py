"""pynixd's own settings on an `ssh-ng://` client's SSH command (`pynixd/command_options.py`).

Nix runs `remote-program`'s words, then `--stdio` (`ssh-store.cc:227-233`), and sends no `SetOptions`
(`ssh-store.cc:92-99`).
"""

from __future__ import annotations

import pytest

from pynixd.command_options import CommandOptions, PynixdOption, parse_command
from pynixd.serde.auth import Role


def test_a_trusted_client_sets_its_pool() -> None:
    parsed = parse_command("nix-daemon --option pynixd-pool big --stdio", Role.ADMIN)
    assert parsed == CommandOptions(Role.ADMIN, {PynixdOption.POOL: "big"})


def test_the_plain_command_sets_nothing() -> None:
    assert parse_command("nix-daemon --stdio", Role.ADMIN) == CommandOptions(Role.ADMIN)


@pytest.mark.parametrize("words", ["--store /mnt", "--store=/mnt"])
def test_another_store_is_named_as_ignored(words: str) -> None:
    """`?remote-store=/mnt` (`ssh-store.cc:229`): the client works on pynixd's own store. nixidae/nixidae#2303."""
    (warning,) = parse_command(f"nix-daemon --stdio {words}", Role.ADMIN).warnings
    assert warning.startswith("ignoring '--store /mnt'")


@pytest.mark.parametrize("store", ["auto", "daemon"])
def test_the_machines_own_store_needs_no_warning(store: str) -> None:
    assert parse_command(f"nix-daemon --stdio --store {store}", Role.ADMIN) == CommandOptions(Role.ADMIN)


def test_a_client_gives_up_its_trust() -> None:
    """`nix-daemon --force-untrusted` (`daemon.cc`, `runDaemon`). nixidae/security#97."""
    parsed = parse_command("nix-daemon --force-untrusted --option pynixd-pool big --stdio", Role.ADMIN)
    assert parsed.role == Role.USER
    assert parsed.options == {}
    assert parse_command("nix-daemon --force-untrusted 'x --stdio", Role.ADMIN).role == Role.USER


def test_no_client_takes_trust() -> None:
    assert parse_command("nix-daemon --force-trusted --stdio", Role.USER).role == Role.USER
    assert parse_command("nix-daemon --stdio", Role.ADMIN).role == Role.ADMIN


def test_an_untrusted_client_may_not_steer() -> None:
    parsed = parse_command("nix-daemon --option pynixd-pool big --stdio", Role.USER)
    assert parsed.options == {}
    assert parsed.warnings == (
        "ignoring the client-specified setting 'pynixd-pool', because it is a restricted setting and you are not a"
        " trusted user",
    )


def test_a_nix_setting_is_refused_with_a_warning() -> None:
    """It would reach no upstream daemon, so pynixd says so instead of taking it in part."""
    parsed = parse_command("nix-daemon --option max-jobs 0 --stdio", Role.ADMIN)
    assert parsed.options == {}
    assert parsed.warnings == ("ignoring the setting 'max-jobs' on the SSH command: pynixd reads only its own there",)


def test_an_unknown_pynixd_setting_is_named() -> None:
    parsed = parse_command("nix-daemon --option pynixd-pol big --stdio", Role.ADMIN)
    assert parsed == CommandOptions(Role.ADMIN, warnings=("unknown setting 'pynixd-pol'",))


def test_a_truncated_option_is_named() -> None:
    parsed = parse_command("nix-daemon --option pynixd-pool", Role.ADMIN)
    assert parsed.options == {}
    assert len(parsed.warnings) == 1


def test_an_unbalanced_quote_sets_nothing() -> None:
    parsed = parse_command("nix-daemon --option pynixd-pool 'big --stdio", Role.ADMIN)
    assert parsed.options == {}
    assert parsed.warnings[0].startswith("ignoring the SSH command's settings")
