"""An SSH store logs in as `ssh` does with the same config files, which is how Nix connects.

Real asyncssh connections on loopback. nixidae/nixidae#2307, nixidae/nixidae#2308, nixidae/nixidae#2309.
"""

from __future__ import annotations

import contextlib
import functools
import time
from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import store_url
from pynixd.config import PynixdSettings, SSHSubprocessStoreSpec
from pynixd.machines import Machine
from pynixd.session_builders import builder_spec
from pynixd.ssh_options import SSHOptions, parse
from pynixd.store.ssh import SSHSubprocessStore
from pynixd.store_url import SSH_NG_BUILDER_CONNECT_TIMEOUT, SSH_NG_CONNECT_TIMEOUT, spec_for

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd.config import StoreSpecBase


@pytest.fixture(autouse=True)
def _record(known_hosts: Path) -> None:
    """The record of host keys is this test's own file."""


def _key_file(directory: Path, name: str) -> tuple[Path, str]:
    """A new private key in *directory*, and its public line."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    path = directory / name
    path.write_bytes(key.export_private_key())
    path.chmod(0o600)
    return path, key.export_public_key().decode()


async def _encrypted_key(path: Path) -> None:
    """:mod:`asyncssh` needs ``bcrypt`` to write one, so OpenSSH does."""
    await anyio.run_process(["ssh-keygen", "-q", "-t", "ed25519", "-N", "a passphrase", "-f", str(path)])


@contextlib.asynccontextmanager
async def _server(authorized: str) -> AsyncIterator[int]:
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
        authorized_client_keys=asyncssh.import_authorized_keys(authorized),
    )
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        server.close()
        await server.wait_closed()


def _config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *lines: str) -> None:
    """An ssh_config with *lines* in place of the user's and the host's."""
    path = tmp_path / "ssh_config"
    path.write_text("".join(f"{line}\n" for line in lines))
    monkeypatch.setattr(store_url, "SSH_NG_CONFIG_FILES", (str(path),))


async def _login(spec: StoreSpecBase | None) -> None:
    assert isinstance(spec, SSHSubprocessStoreSpec)
    conn = await SSHSubprocessStore(spec).ensure_ssh()
    conn.close()
    await conn.wait_closed()


async def test_the_config_s_key_is_tried_beside_ssh_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Nix passes `ssh-key` as `-i` (`ssh.cc:111`), which adds a key to those of the config."""
    own, _ = _key_file(tmp_path, "own")
    config_key, authorized = _key_file(tmp_path, "config_key")
    _config(monkeypatch, tmp_path, f"IdentityFile {config_key}")
    async with _server(authorized) as port:
        await _login(spec_for(f"ssh-ng://nix@127.0.0.1:{port}?ssh-key={own}"))


@pytest.mark.parametrize("own", [False, True])
async def test_an_encrypted_key_of_the_config_is_skipped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, own: bool
) -> None:
    """`ssh` with no terminal cannot ask for the passphrase, and goes on to the next key."""
    locked = tmp_path / "locked"
    await _encrypted_key(locked)
    usable, authorized = _key_file(tmp_path, "usable")
    _config(monkeypatch, tmp_path, f"IdentityFile {locked}", *([] if own else [f"IdentityFile {usable}"]))
    async with _server(authorized) as port:
        await _login(spec_for(f"ssh-ng://nix@127.0.0.1:{port}{f'?ssh-key={usable}' if own else ''}"))


@contextlib.asynccontextmanager
async def _silent() -> AsyncIterator[int]:
    """A host that takes the connection and never says a word."""
    async with await anyio.create_tcp_listener(local_host="127.0.0.1") as listener, anyio.create_task_group() as tg:

        async def hold(stream: anyio.abc.SocketStream) -> None:
            async with stream:
                await anyio.sleep_forever()

        tg.start_soon(functools.partial(listener.serve, hold))
        yield listener.extra(anyio.abc.SocketAttribute.local_port)
        tg.cancel_scope.cancel()


async def test_the_config_s_connect_timeout_wins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _config(monkeypatch, tmp_path, "ConnectTimeout 1")
    async with _silent() as port:
        started = time.monotonic()
        with pytest.raises((asyncssh.Error, OSError)):
            await _login(spec_for(f"ssh-ng://nix@127.0.0.1:{port}"))
    assert time.monotonic() - started < SSH_NG_CONNECT_TIMEOUT / 2


def _timeout(spec: StoreSpecBase | None) -> tuple[float | None, float | None]:
    assert isinstance(spec, SSHSubprocessStoreSpec)
    return spec.connect_timeout, spec.default_connect_timeout


def test_a_builder_has_longer_to_connect_than_a_cache(tmp_path: Path) -> None:
    machine = Machine(store_uri="ssh-ng://nix@builder", systems=frozenset({"x86_64-linux"}))
    settings = PynixdSettings(unix_path=tmp_path / "pynixd.sock")
    assert _timeout(spec_for("ssh-ng://nix@builder")) == (None, SSH_NG_CONNECT_TIMEOUT)
    assert _timeout(builder_spec(machine, settings, "nix")) == (None, SSH_NG_BUILDER_CONNECT_TIMEOUT)
    assert SSH_NG_BUILDER_CONNECT_TIMEOUT > SSH_NG_CONNECT_TIMEOUT


def test_a_configured_builder_has_a_limit_too() -> None:
    """A configured builder whose host took the connection and said nothing never started, and every cache question
    waited for it. nixidae/nixidae#2377."""
    spec = SSHSubprocessStoreSpec(store_id=StoreId("darwin"), host="darwin-build-box.example")
    assert _timeout(spec) == (None, SSH_NG_BUILDER_CONNECT_TIMEOUT)


@pytest.mark.parametrize(
    ("words", "lines"),
    [
        ("", ()),
        ("-p 2222 -i /key", ("Port 2222", "IdentityFile /key")),
        ("-p2222 -4C", ("Port 2222", "AddressFamily inet", "Compression yes")),
        ("-o Port=2222 -oUser=nix -o 'ConnectTimeout 5'", ("Port 2222", "User nix", "ConnectTimeout 5")),
        ("-o 'ProxyCommand=nc -x p=1 %h %p' -J hop", ("ProxyCommand nc -x p=1 %h %p", "ProxyJump hop")),
        ("-i '/a key' -o StrictHostKeyChecking=yes", ('IdentityFile "/a key"', "StrictHostKeyChecking yes")),
        ("-q -T -vv", ()),
    ],
)
def test_nix_sshopts_reads_as_ssh_reads_its_command_line(words: str, lines: tuple[str, ...]) -> None:
    assert parse(words) == SSHOptions(lines)


def test_nix_sshopts_names_what_has_no_effect() -> None:
    options = parse("-c aes256-ctr -o ControlMaster=auto -o Match=all -o Ciphers=x host")
    assert options.lines == ()
    assert set(options.without_effect) == {
        "-c aes256-ctr",
        "-o ControlMaster=auto",
        "-o Match=all",
        "-o Ciphers=x",
        "host",
    }


@pytest.mark.parametrize(
    ("words", "reason"),
    [
        ("-Z", "option -Z not recognized"),
        ("-p", "option -p requires argument"),
        ("-i 'open", "No closing quotation"),
        ("-p 1\n-p 2", "a line break"),
    ],
)
def test_nix_sshopts_that_ssh_refuses_is_an_error(words: str, reason: str) -> None:
    with pytest.raises(ValueError, match=reason):
        parse(words)


async def test_a_store_url_follows_nix_sshopts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The port, the user and the key are in the variable alone, and it wins over the config file."""
    key, authorized = _key_file(tmp_path, "key")
    _config(monkeypatch, tmp_path, "Port 1", "User nobody")
    async with _server(authorized) as port:
        monkeypatch.setenv("NIX_SSHOPTS", f"-p {port} -l nix -i {key}")
        await _login(spec_for("ssh-ng://127.0.0.1"))
        # `-F` names the config file in place of the user's.
        other = tmp_path / "other_config"
        other.write_text(f"Port {port}\nUser nix\nIdentityFile {key}\n")
        monkeypatch.setenv("NIX_SSHOPTS", f"-F {other}")
        await _login(spec_for("ssh-ng://127.0.0.1"))
