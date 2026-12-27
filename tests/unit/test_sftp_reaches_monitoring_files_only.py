"""The SFTP subsystem reads monitoring files and changes nothing.

Any listed key opens it, a `user_keys` key or a build pod's grant as well as an admin. asyncssh's
`SFTPServer` acts on every path a client names, as the daemon's user, unless a subclass says
otherwise, and at SFTP version 3 it offers `posix-rename@openssh.com` and `lsetstat@openssh.com`.
"""

from __future__ import annotations

import contextlib
import inspect
import io
import os
from typing import TYPE_CHECKING

import asyncssh
import pytest
from asyncssh.constants import FXF_READ

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_dir import store_dir
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.sftp_server import PSIMonitorSFTPServer
from pynixd.ssh_server import start_ssh_server
from tests._conftest.ssh_keys import make_ssh_test_keys
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path


@pytest.fixture
async def sftp(tmp_path: Path) -> AsyncIterator[asyncssh.SFTPClient]:
    keys = make_ssh_test_keys(tmp_path)
    ctx = PynixdContext(
        settings=PynixdSettings(),
        _stores={StoreId("local"): MockStore("local", feature_matrix={"x86_64-linux": set()})},
    )
    server = await start_ssh_server(ctx, port=0, user_keys=[keys.user_keys], admin_keys=[keys.admin_keys])
    try:
        async with (
            asyncssh.connect(
                "127.0.0.1",
                server.get_port(),
                username="u",
                client_keys=[keys.user],
                known_hosts=None,
                agent_path=None,
            ) as ssh,
            ssh.start_sftp_client() as client,
        ):
            yield client
    finally:
        server.close()
        await server.wait_closed()


async def test_a_monitoring_file_reads(sftp: asyncssh.SFTPClient) -> None:
    async with sftp.open("/proc/meminfo", "r") as f:
        # A /proc file reports size 0, so the read names its length.
        assert "MemTotal" in await f.read(65536)
    assert (await sftp.statvfs(str(store_dir()))).blocks >= 0


async def test_nothing_else_is_renamed(sftp: asyncssh.SFTPClient, tmp_path: Path) -> None:
    (tmp_path / "a").write_text("a")
    with pytest.raises(asyncssh.SFTPError):
        await sftp.posix_rename(str(tmp_path / "a"), str(tmp_path / "b"))
    assert (tmp_path / "a").exists() and not (tmp_path / "b").exists()


async def test_nothing_else_changes_its_mode(sftp: asyncssh.SFTPClient, tmp_path: Path) -> None:
    target = tmp_path / "f"
    target.write_text("f")
    target.chmod(0o600)
    with pytest.raises(asyncssh.SFTPError):
        await sftp.chmod(str(target), 0o4777, follow_symlinks=False)
    with pytest.raises(asyncssh.SFTPError):
        await sftp.chmod(str(target), 0o4777)
    assert target.stat().st_mode & 0o7777 == 0o600


async def test_nothing_else_is_read_or_resolved(sftp: asyncssh.SFTPClient, tmp_path: Path) -> None:
    (tmp_path / "secret").write_text("secret")
    os.symlink(tmp_path / "secret", tmp_path / "link")
    with pytest.raises(asyncssh.SFTPError):
        await sftp.readlink(str(tmp_path / "link"))
    with pytest.raises(asyncssh.SFTPError):
        await sftp.statvfs(str(tmp_path))
    with pytest.raises(asyncssh.SFTPError):
        await sftp.realpath(str(tmp_path / "link"))
    with pytest.raises(asyncssh.SFTPError):
        await sftp.open(str(tmp_path / "secret"), "r")


async def test_a_path_that_changes_after_the_check_opens_what_was_checked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """nixidae/security#92."""
    link, other = tmp_path / "link", tmp_path / "other"
    other.write_text("other")
    link.symlink_to("/proc/meminfo")
    server = object.__new__(PSIMonitorSFTPServer)
    monkeypatch.setattr(server, "_chroot", None, raising=False)
    resolve = server._resolve

    async def resolve_then_change(path: bytes) -> str:
        resolved = await resolve(path)
        link.unlink(missing_ok=True)
        link.symlink_to(other)
        return resolved

    monkeypatch.setattr(server, "_resolve", resolve_then_change)
    file = await server.open(str(link).encode(), FXF_READ, asyncssh.SFTPAttrs())
    assert isinstance(file, io.IOBase)
    with contextlib.closing(file):
        assert b"MemTotal" in file.read()


_NO_FILE = {"read", "write", "close", "fstat", "fsetstat", "fstatvfs", "fsync", "lock", "unlock"} | {
    "map_path",
    "reverse_map_path",
}
"""Methods that take an open file, which only an allowed `open` gives, or only spell a path."""


def test_every_method_that_names_a_path_is_ours() -> None:
    """A method asyncssh adds later acts on any path until this class answers it."""
    named = {
        name
        for name, method in inspect.getmembers(asyncssh.SFTPServer, inspect.isfunction)
        if not name.startswith("_")
        and name not in _NO_FILE
        and {"path", "oldpath", "newpath", "filename"} & set(inspect.signature(method).parameters)
    }
    assert named, "the scan found no method"
    missing = sorted(name for name in named if name not in vars(PSIMonitorSFTPServer))
    assert missing == []
