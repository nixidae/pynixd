"""pynixd's HTTPS requests see a CA file that comes or changes after the start (nixidae/nixidae#2515)."""

from __future__ import annotations

import ast
import datetime
import ipaddress
import os
import re
import ssl
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Final

import aiohttp
import pytest
from aiohttp import web
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from nix_daemon_protocol.ids import StoreId
from pynixd import ca_trust
from pynixd.config import HTTPBinaryCacheSpec
from pynixd.exceptions import CacheUnopened
from pynixd.store.http_binary_cache import HTTPBinaryCacheStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

PACKAGE: Final = Path(ca_trust.__file__).parent
A_SESSION: Final = re.compile(r"(session|_http)(\(\))?$")
"""What aiohttp's sessions are called here, as a value or as the call that answers it.

``self._http`` and ``self._require_session()`` match; ``self._headers`` and ``session.cookies`` do not.
"""
NO_TLS: Final = {"end_notice.py", "vivarium.py"}
"""A machine's metadata service over plain HTTP, and a Unix socket."""


class Authority:
    """A CA made for one test: its certificate, and a server certificate for 127.0.0.1 under it."""

    def __init__(self, directory: Path, name: str) -> None:
        key = ec.generate_private_key(ec.SECP256R1())
        self._name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
        self._key = key
        root = self._certificate(
            self._name,
            key.public_key(),
            x509.BasicConstraints(ca=True, path_length=None),
            x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
        )
        self.pem = root.public_bytes(serialization.Encoding.PEM)
        server = ec.generate_private_key(ec.SECP256R1())
        leaf = self._certificate(
            x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "cache")]),
            server.public_key(),
            x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
        )
        file = directory / f"{name}-server.pem"
        file.write_bytes(
            server.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
            )
            + leaf.public_bytes(serialization.Encoding.PEM)
        )
        self.served = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        self.served.load_cert_chain(file)

    def _certificate(
        self, subject: x509.Name, key: ec.EllipticCurvePublicKey, *extensions: x509.ExtensionType
    ) -> x509.Certificate:
        now = datetime.datetime.now(datetime.UTC)
        ours = self._key.public_key()
        builder = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(self._name)
            .public_key(key)
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=1))
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(key), critical=False)
            .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ours), critical=False)
        )
        for extension in extensions:
            builder = builder.add_extension(extension, critical=not isinstance(extension, x509.SubjectAlternativeName))
        return builder.sign(self._key, hashes.SHA256())


@pytest.fixture
def ca_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The one file that OpenSSL reads the certificates from. It does not exist yet."""
    file = tmp_path / "ca.pem"
    monkeypatch.setenv("SSL_CERT_FILE", str(file))
    monkeypatch.setenv(ca_trust.NIX_CERT_FILE_ENV, str(file))
    monkeypatch.setenv("SSL_CERT_DIR", str(tmp_path / "no-directory"))
    monkeypatch.setattr(ca_trust, "_process", ca_trust.CaTrust(every=0))
    return file


def _store(name: str, url: str) -> HTTPBinaryCacheStore:
    return HTTPBinaryCacheStore(HTTPBinaryCacheSpec(store_id=StoreId(name), url=url))


@asynccontextmanager
async def _cache(authority: Authority) -> AsyncIterator[str]:
    """An HTTPS cache at 127.0.0.1 whose certificate *authority* signed."""

    async def info(request: web.Request) -> web.Response:
        if request.transport is None:
            raise RuntimeError("the client has gone")
        spoken = request.transport.get_extra_info("ssl_object").selected_alpn_protocol()
        return web.Response(text="StoreDir: /nix/store\nPriority: 7\n", headers={"Spoken": str(spoken)})

    app = web.Application()
    app.router.add_get("/nix-cache-info", info)
    runner = web.AppRunner(app, shutdown_timeout=1)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=authority.served)
        await site.start()
        yield f"https://127.0.0.1:{runner.addresses[0][1]}"
    finally:
        await runner.cleanup()


async def test_a_cache_opens_once_the_certificates_are_there(ca_file: Path, tmp_path: Path) -> None:
    authority = Authority(tmp_path, "first")
    async with _cache(authority) as url:
        store = _store("cache", url)
        await store.start()
        try:
            assert not store.opened
            ca_file.write_bytes(authority.pem)

            # What `_open_after_cooldown` asks after its pause.
            assert (await store._load_cache_info())["Priority"] == "7"
        finally:
            await store.close()


async def test_a_replaced_file_trusts_the_new_authority_and_not_the_old_one(ca_file: Path, tmp_path: Path) -> None:
    """As a Kubernetes volume replaces it: another file under the same name."""
    old, new = Authority(tmp_path, "old"), Authority(tmp_path, "new")
    ca_file.write_bytes(old.pem)
    async with _cache(old) as old_url, _cache(new) as new_url:
        of_old = _store("old", old_url)
        of_new = _store("new", new_url)
        await of_old.start()
        await of_new.start()
        try:
            assert (of_old.opened, of_new.opened) == (True, False)
            replacement = tmp_path / "next.pem"
            replacement.write_bytes(new.pem)
            os.replace(replacement, ca_file)

            assert (await of_new._load_cache_info())["Priority"] == "7"
            with pytest.raises(CacheUnopened, match="CERTIFICATE_VERIFY_FAILED"):
                await of_old._load_cache_info()
        finally:
            await of_old.close()
            await of_new.close()


@pytest.mark.parametrize("variable", ["SSL_CERT_FILE", ca_trust.NIX_CERT_FILE_ENV])
async def test_each_variable_alone_names_the_file(
    variable: str, ca_file: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("SSL_CERT_FILE", ca_trust.NIX_CERT_FILE_ENV):
        monkeypatch.delenv(name)
    monkeypatch.setenv(variable, str(ca_file))
    before = await ca_trust.context()

    ca_file.write_bytes(Authority(tmp_path, "late").pem)

    assert await ca_trust.context() is not before


async def test_the_default_file_is_asked_again(ca_file: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """nixpkgs' OpenSSL names another default file while the one in ``/etc`` is missing."""
    monkeypatch.delenv("SSL_CERT_FILE")
    monkeypatch.delenv(ca_trust.NIX_CERT_FILE_ENV)
    real = ssl.get_default_verify_paths()

    def paths() -> ssl.DefaultVerifyPaths:
        return real._replace(openssl_cafile=str(ca_file if ca_file.exists() else tmp_path / "profile.crt"))

    monkeypatch.setattr(ssl, "get_default_verify_paths", paths)
    before = await ca_trust.context()

    ca_file.write_bytes(Authority(tmp_path, "etc").pem)

    assert await ca_trust.context() is not before


async def test_a_half_written_file_is_read_again_when_it_is_whole(ca_file: Path, tmp_path: Path) -> None:
    pem = Authority(tmp_path, "slow").pem
    ca_file.write_bytes(pem[:100])
    assert not (await ca_trust.context()).get_ca_certs()

    ca_file.write_bytes(pem)

    assert len((await ca_trust.context()).get_ca_certs()) == 1


async def test_a_file_that_changes_while_it_is_read_is_read_again(
    ca_file: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    read = ca_trust._new_context

    def change_after_the_read() -> ssl.SSLContext:
        made = read()
        monkeypatch.setattr(ca_trust, "_new_context", read)
        ca_file.write_bytes(Authority(tmp_path, "during").pem)
        return made

    monkeypatch.setattr(ca_trust, "_new_context", change_after_the_read)
    assert not (await ca_trust.context()).get_ca_certs()

    assert len((await ca_trust.context()).get_ca_certs()) == 1


def test_every_request_of_aiohttp_names_the_context() -> None:
    """One without it would trust what the file held when aiohttp was imported."""
    without = []
    for file in sorted(PACKAGE.rglob("*.py")):
        source = file.read_text()
        if "aiohttp" not in source or file.name in NO_TLS:
            continue
        for node in ast.walk(ast.parse(source)):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in {"get", "post", "put", "request", "delete", "head"}
                and A_SESSION.search(ast.unparse(node.func.value))
                and any(keyword.arg in {"headers", "data"} for keyword in node.keywords)
                and not any(keyword.arg == "ssl" for keyword in node.keywords)
            ):
                without.append(f"{file.relative_to(PACKAGE)}:{node.lineno}")

    assert without == []


async def test_requests_share_one_context_while_the_file_stays(ca_file: Path, tmp_path: Path) -> None:
    """A context for each request would read the whole file each time, and no connection would be used twice."""
    ca_file.write_bytes(Authority(tmp_path, "one").pem)

    first = await ca_trust.context()

    assert await ca_trust.context() is first
    ca_file.unlink()
    assert await ca_trust.context() is not first


async def test_the_files_are_looked_at_once_in_a_while_and_never_on_the_loop(
    ca_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = 100.0
    on_the_loop: list[bool] = []
    look = ca_trust._look

    def noted(made: tuple[ca_trust.Stamp, ssl.SSLContext] | None) -> tuple[ca_trust.Stamp, ssl.SSLContext]:
        on_the_loop.append(threading.current_thread() is threading.main_thread())
        return look(made)

    monkeypatch.setattr(ca_trust, "_look", noted)
    trust = ca_trust.CaTrust(every=1, now=lambda: clock)
    first = await trust.context()
    ca_file.write_text("changed")
    clock = 100.9
    assert await trust.context() is first

    clock = 101.0

    assert await trust.context() is not first
    assert on_the_loop == [False, False]


async def test_the_context_speaks_http_1_as_aiohttps_own_does(ca_file: Path, tmp_path: Path) -> None:
    """A server that prefers HTTP/2 would else get a protocol that aiohttp does not speak."""
    authority = Authority(tmp_path, "alpn")
    authority.served.set_alpn_protocols(["h2", "http/1.1"])
    ca_file.write_bytes(authority.pem)
    async with (
        _cache(authority) as url,
        aiohttp.ClientSession() as session,
        session.get(f"{url}/nix-cache-info", ssl=await ca_trust.context()) as answer,
    ):
        assert answer.headers["Spoken"] == "http/1.1"
