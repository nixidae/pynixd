"""SSH keys that a plugin names: who gets in, and who stays. nixidae/nixidae#2509, ``docs/design/ssh-key-sources.md``."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import _optional
from pynixd.build_grant import BuildGrant, Grants
from pynixd.config import PynixdSettings
from pynixd.context import PynixdContext
from pynixd.serde.auth import Role
from pynixd.ssh_auth import MAX_LABEL, MAX_LINE, read_source_keys
from pynixd.ssh_key_sources import MAX_KEYS, KeySources
from pynixd.ssh_server import SSHKeyring, _NixSSHServer, start_ssh_server
from pynixd.ssh_startups import Startups
from tests._conftest.ssh_keys import make_ssh_test_keys
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable
    from pathlib import Path

    from asyncssh import SSHAcceptor, SSHClientConnection, SSHKey

    from pynixd.ssh_auth import SourceKeys

PEER = "192.0.2.7"


def _key(algorithm: str = "ssh-ed25519") -> SSHKey:
    return asyncssh.generate_private_key(algorithm)


def _line(key: SSHKey) -> str:
    """As a plugin gives it: the type and the base64, and no comment."""
    return " ".join(key.export_public_key().decode().split()[:2])


def _context(sources: KeySources) -> PynixdContext:
    store = MockStore("local", feature_matrix={"x86_64-linux": set()})
    return PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): store}, key_sources=sources)


@asynccontextmanager
async def _listening(ctx: PynixdContext, *, user_keys: Iterable[Path] = ()) -> AsyncGenerator[SSHAcceptor]:
    server = await start_ssh_server(ctx, port=0, user_keys=list(user_keys))
    try:
        yield server
    finally:
        server.close()
        await server.wait_closed()


def _connect(
    server: SSHAcceptor, *keys: SSHKey
) -> asyncssh.misc._ACMWrapper[SSHClientConnection]:  # the type that `asyncssh.connect` returns
    return asyncssh.connect(
        "127.0.0.1", server.get_port(), username="admin", client_keys=list(keys), known_hosts=None, agent_path=None
    )


async def _refused(server: SSHAcceptor, key: SSHKey) -> bool:
    try:
        async with _connect(server, key):
            return False
    except asyncssh.PermissionDenied:
        return True


# The list of a plugin.


def test_a_bad_entry_leaves_the_good_ones() -> None:
    good, small = _key(), asyncssh.generate_private_key("ssh-rsa", key_size=1024)
    authority = _key()
    certificate = authority.generate_user_certificate(good, "somebody").export_certificate().decode()
    read = read_source_keys(
        [
            (_line(small), "small"),
            ("ssh-ed25519 AAAA", "broken"),
            ("nonsense", "one word"),
            ("", "empty"),
            (f"{_line(good)} a comment", "comment"),
            (f'from="*" {_line(good)}', "options"),
            (" ".join(certificate.split()[:2]), "certificate"),
            (_line(good).replace("ssh-ed25519", "ssh-rsa", 1), "another type"),
            (good.export_public_key("pkcs8-pem").decode(), "pem"),
            (_line(good), "good"),
        ]
    )
    assert read.keys == {good.public_data: ("good",)}
    assert [one.split(":")[0] for one in read.left_out] == [
        "small",
        "broken",
        "one word",
        "empty",
        "comment",
        "options",
        "certificate",
        "another type",
        "pem",
    ]


def test_an_entry_of_any_shape_leaves_the_good_ones() -> None:
    """One person's entry must not keep the keys that others removed."""
    good = _key()
    strange: list[Any] = [
        (f"{_line(good)}{'A' * MAX_LINE}", "long"),
        (_line(good), None),
        (None, "no key"),
        (_line(good),),
        None,
        7,
    ]
    read = read_source_keys([*strange, (_line(good), "good")])
    assert read.keys == {good.public_data: ("good",)}
    assert len(read.left_out) == len(strange)
    assert read.left_out[0].startswith("long: longer than")


def test_a_large_rsa_key_counts() -> None:
    key = asyncssh.generate_private_key("ssh-rsa", key_size=2048)
    assert read_source_keys([(_line(key), "rsa")]).keys == {key.public_data: ("rsa",)}


def test_one_key_two_times_is_one_key_with_both_labels() -> None:
    key = _key()
    read = read_source_keys([(_line(key), "laptop"), (f"  {_line(key)}\n", "phone"), (_line(key), "laptop")])
    assert read.keys == {key.public_data: ("laptop", "phone")}


def test_a_long_label_is_cut() -> None:
    key = _key()
    assert read_source_keys([(_line(key), "x" * 1000)]).keys == {key.public_data: ("x" * MAX_LABEL,)}


async def test_a_list_that_is_too_long_keeps_the_one_before() -> None:
    sources = KeySources()
    keys, key = sources.new_set("s"), _key()
    await keys.replace([(_line(key), "mine")])
    with pytest.raises(ValueError, match="more than"):
        await keys.replace((_line(key), str(n)) for n in range(MAX_KEYS + 1))
    assert sources.labels_of(key.public_data) == ("mine",)


async def test_an_older_list_that_is_slow_does_not_come_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """A removed key would return with it."""
    key, sources = _key(), KeySources()
    keys = sources.new_set("s")
    reading, go_on = anyio.Event(), anyio.Event()
    read = _optional.ssh_auth.read_source_keys

    def slow(entries: Iterable[tuple[str, str]]) -> SourceKeys:
        if entries:
            anyio.from_thread.run_sync(reading.set)
            anyio.from_thread.run(go_on.wait)
        return read(entries)

    monkeypatch.setattr(_optional.ssh_auth, "read_source_keys", slow)
    async with anyio.create_task_group() as tg:
        tg.start_soon(keys.replace, [(_line(key), "old")])
        await reading.wait()
        tg.start_soon(keys.replace, [])
        await anyio.wait_all_tasks_blocked()
        go_on.set()
    assert sources.labels_of(key.public_data) is None


# The keyring.


def _offered() -> SSHKey:
    """As the server sees the key of a client: the public part alone."""
    return _key().convert_to_public()


async def test_a_source_admits_a_user_whatever_the_name(tmp_path: Path) -> None:
    sources, key = KeySources(), _offered()
    await sources.new_set("s").replace([(_line(key), "mine")])
    keyring = SSHKeyring([tmp_path / "gone"], [], {"admin"}, sources=sources)
    login = await keyring.login_of(key, PEER, "admin")
    assert login is not None
    assert (login.role, login.command, login.labels) == (Role.USER, None, ("mine",))
    assert await keyring.login_of(_offered(), PEER, "admin") is None


@pytest.mark.parametrize(
    ("options", "admitted"),
    [
        ("", True),
        ('command="nix-daemon --stdio" ', True),
        ('from="198.51.100.1" ', False),
        ('expiry-time="20200101" ', False),
        ("cert-authority ", False),
        ("verify-required ", False),
        ('from="unclosed ', False),
    ],
)
async def test_what_a_file_says_of_a_key_stays(tmp_path: Path, options: str, admitted: bool) -> None:
    sources, key = KeySources(), _offered()
    await sources.new_set("s").replace([(_line(key), "mine")])
    listed = tmp_path / "keys"
    listed.write_text(f"{options}{_line(key)} me\n")
    login = await SSHKeyring([listed], [], sources=sources).login_of(key, PEER, "x")
    assert (login is not None) == admitted
    if login is not None:
        assert login.labels is None


async def test_a_line_that_admits_goes_before_one_that_refuses(tmp_path: Path) -> None:
    key, refuses, admits = _offered(), tmp_path / "admins", tmp_path / "users"
    refuses.write_text(f'expiry-time="20200101" {_line(key)}\n')
    admits.write_text(f"{_line(key)}\n")
    login = await SSHKeyring([admits], [refuses]).login_of(key, PEER, "x")
    assert login is not None
    assert login.role == Role.USER


async def test_a_comment_lists_no_key(tmp_path: Path) -> None:
    sources, key = KeySources(), _offered()
    await sources.new_set("s").replace([(_line(key), "mine")])
    listed = tmp_path / "keys"
    listed.write_text(f"  # {_line(key)}\n")
    assert await SSHKeyring([listed], [], sources=sources).login_of(key, PEER, "x") is not None


async def test_the_grant_of_a_build_pod_goes_first() -> None:
    sources, key, grants = KeySources(), _offered(), Grants()
    await sources.new_set("s").replace([(_line(key), "mine")])
    grants.grant(key.export_public_key().decode(), BuildGrant("/nix/store/x.drv", frozenset()))
    login = await SSHKeyring([], [], grants=grants, sources=sources).login_of(key, PEER, "x")
    assert login is not None
    assert login.labels is None


# Connections.


async def test_a_removed_key_ends_its_connections_on_every_socket() -> None:
    sources, leaves, stays = KeySources(), _key(), _key()
    ctx = _context(sources)
    async with _listening(ctx) as one, _listening(ctx) as other:
        assert await _refused(one, leaves)
        keys = sources.new_set("s")
        await keys.replace([(_line(leaves), "a"), (_line(stays), "b")])
        async with _connect(one, leaves) as first, _connect(other, leaves) as second, _connect(one, stays) as third:
            sftp = await second.start_sftp_client()
            await keys.replace([(_line(stays), "b")])
            await first.wait_closed()
            await second.wait_closed()
            with pytest.raises((asyncssh.SFTPError, asyncssh.ConnectionLost)):
                await sftp.stat("/proc/meminfo")
            assert await _refused(one, leaves)
            async with third.start_sftp_client() as works:
                await works.stat("/proc/meminfo")


async def test_a_key_of_two_sources_goes_with_the_last() -> None:
    sources, key = KeySources(), _key()
    one, other = sources.new_set("one"), sources.new_set("other")
    async with _listening(_context(sources)) as server:
        await one.replace([(_line(key), "a")])
        await other.replace([(_line(key), "b")])
        assert sources.labels_of(key.public_data) == ("a", "b")
        async with _connect(server, key) as conn:
            await one.replace([])
            async with conn.start_sftp_client() as works:
                await works.stat("/proc/meminfo")
            sources.drop(other)
            await conn.wait_closed()


async def test_a_login_by_a_file_stays(tmp_path: Path) -> None:
    keys, sources = make_ssh_test_keys(tmp_path), KeySources()
    key = asyncssh.read_private_key(str(keys.user))
    named = sources.new_set("s")
    async with _listening(_context(sources), user_keys=[keys.user_keys]) as server:
        await named.replace([(_line(key), "also there")])
        async with _connect(server, key) as conn:
            await named.replace([])
            async with conn.start_sftp_client() as works:
                await works.stat("/proc/meminfo")


async def test_the_key_of_the_login_counts_and_not_one_that_was_asked_for(tmp_path: Path) -> None:
    """A client may ask for a source's key, and then log in with one of a file."""
    keys, sources, asked = make_ssh_test_keys(tmp_path), KeySources(), _key()
    named = sources.new_set("s")
    await named.replace([(_line(asked), "asked")])

    class _OnlyPublic(asyncssh.SSHKeyPair):
        """It has the public part of *asked*, and signs nothing that holds."""

        def __init__(self) -> None:
            super().__init__(
                b"ssh-ed25519", b"ssh-ed25519", (b"ssh-ed25519",), (b"ssh-ed25519",), asked.public_data, None
            )

        def sign(self, data: bytes) -> bytes:
            return _key().sign(data, b"ssh-ed25519")

    async with (
        _listening(_context(sources), user_keys=[keys.user_keys]) as server,
        asyncssh.connect(
            "127.0.0.1",
            server.get_port(),
            username="x",
            client_keys=[_OnlyPublic(), str(keys.user)],
            known_hosts=None,
            agent_path=None,
        ) as conn,
    ):
        await named.replace([])
        async with conn.start_sftp_client() as works:
            await works.stat("/proc/meminfo")


class _Conn:
    """A connection that asks once, with its signature: a client need not ask about a key before it signs."""

    def __init__(self) -> None:
        self.aborted = False

    def get_extra_info(self, name: str) -> object:
        return (PEER, 22) if name == "peername" else None

    def set_extra_info(self, **info: object) -> None:
        pass

    def abort(self) -> None:
        self.aborted = True


async def _gets_in(sources: KeySources, key: SSHKey) -> bool:
    conn = _Conn()
    server = _NixSSHServer(SSHKeyring([], [], sources=sources), Startups(1))
    server.connection_made(conn)  # type: ignore[arg-type]  # a stand-in
    admitted = await server.validate_public_key("x", key)
    # What the loop has to do by now: a removal that came in between.
    await anyio.wait_all_tasks_blocked()
    return admitted and not conn.aborted


async def test_a_key_removed_right_after_the_look_ends_the_login(monkeypatch: pytest.MonkeyPatch) -> None:
    """With a wait after the look, the removal would find no note, and the connection would live on."""
    sources, key = KeySources(), _offered()
    named = sources.new_set("s")
    await named.replace([(_line(key), "mine")])
    assert await _gets_in(sources, key)
    look = KeySources.labels_of

    def remove() -> None:
        named.keys = {}
        sources.end_removed()

    def then_removed(self: KeySources, public_data: bytes) -> tuple[str, ...] | None:
        found = look(self, public_data)
        if found is not None:
            asyncio.get_running_loop().call_soon(remove)
        return found

    monkeypatch.setattr(KeySources, "labels_of", then_removed)
    assert not await _gets_in(sources, key)


async def test_a_key_removed_between_question_and_signature_is_refused() -> None:
    sources, key = KeySources(), _key()
    named = sources.new_set("s")
    await named.replace([(_line(key), "mine")])
    signed = anyio.Event()

    class _Slow(asyncssh.SSHKeyPair):
        def __init__(self) -> None:
            super().__init__(
                b"ssh-ed25519", b"ssh-ed25519", (b"ssh-ed25519",), (b"ssh-ed25519",), key.public_data, None
            )

        async def sign_async(self, data: bytes) -> bytes:
            await named.replace([])
            signed.set()
            return key.sign(data, b"ssh-ed25519")

    async with _listening(_context(sources)) as server:
        with pytest.raises((asyncssh.Error, OSError)):
            async with asyncssh.connect(
                "127.0.0.1",
                server.get_port(),
                username="x",
                client_keys=[_Slow()],
                known_hosts=None,
                agent_path=None,
            ):
                pass
    assert signed.is_set()


async def test_a_key_removed_while_the_files_are_read_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    sources, key = KeySources(), _offered()
    named = sources.new_set("s")
    await named.replace([(_line(key), "mine")])
    reading, go_on = anyio.Event(), anyio.Event()
    listed = SSHKeyring._listed

    def slow(self: SSHKeyring, asked: SSHKey, peer: str) -> object:
        anyio.from_thread.run_sync(reading.set)
        anyio.from_thread.run(go_on.wait)
        return listed(self, asked, peer)

    monkeypatch.setattr(SSHKeyring, "_listed", slow)
    answers: list[bool] = []

    async def logs_in() -> None:
        answers.append(await _gets_in(sources, key))

    async with anyio.create_task_group() as tg:
        tg.start_soon(logs_in)
        await reading.wait()
        await named.replace([])
        go_on.set()
    assert answers == [False]


async def test_a_connection_that_ends_leaves_no_note() -> None:
    sources, key = KeySources(), _key()
    await sources.new_set("s").replace([(_line(key), "mine")])
    async with _listening(_context(sources)) as server, _connect(server, key):
        assert len(sources._logins) == 1
    assert not sources._logins
