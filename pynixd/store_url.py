"""Substituter URLs, and the store spec each one opens: Nix's store registry.

Nix maps a URL scheme to a store config (``Implementations``,
``store-registration.hh:54``). Here a scheme maps to a function from the parsed
URL to a spec. A scheme with no entry, or a parameter its entry does not
read, gives ``None``, and the daemon answers for that substituter: pynixd never
drops a setting the user wrote. ``docs/design/store-model.md``.
"""

from __future__ import annotations

import base64
import binascii
import functools
import hashlib
import ipaddress
import os
import posixpath
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Final
from urllib.parse import quote, unquote, urlsplit

import structlog

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_dir import store_dir
from pynixd_store.roots import abs_path
from pynixd_store.url import (
    decode_query,
    display_url,
    is_file_transport,
    query_error,
    split_url,
    url_error,
    without_password,
)

from . import ssh_options
from .config import (
    ExternalUnixStoreSpec,
    HTTPBinaryCacheSpec,
    LocalBinaryCacheSpec,
    LocalStoreSubstituterSpec,
    NixkubeStoreRequestSpec,
    S3BinaryCacheSpec,
    SSHSubprocessStoreSpec,
)
from .constants import OPENSSH_CONFIG_FILES
from .ssh_options import SSHOptions

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from .config import PynixdSettings, StoreSpecBase

log = structlog.get_logger(__name__)

_LOOPBACK_HOSTS: Final = frozenset({"127.0.0.1", "::1", "localhost"})
_SUBSTITUTER_PARAMS: Final = frozenset({"trusted", "priority", "want-mass-query"})
_BINARY_CACHE_PARAMS: Final = frozenset({"store"})
"""What each binary cache reads beside a substituter's own: ``StoreDirConfig::storeDir``."""


@dataclass(frozen=True, slots=True)
class StoreReference:
    """A store URL taken apart, as Nix's ``StoreReference`` (``store-reference.hh``)."""

    scheme: str
    authority: str
    path: str
    params: Mapping[str, str]

    @classmethod
    def parse(cls, url: str) -> StoreReference:
        """*url* in parts, as ``StoreReference::parse`` (``store-reference.cc:72``) reads it; :exc:`StoreURLError` where Nix
        refuses it.

        A URL that ``parseURL`` reads keeps its scheme as written: :func:`urlsplit` lowers its case, and Nix's store registry
        matches it exactly. Any other text takes Nix's fallback (:meth:`_fallback`).
        """
        if url_error(url) is not None:
            return cls._fallback(url)
        split = split_url(url)
        scheme = url.partition(":")[0]
        # `url.cc:191`: a file URL with no path names the root.
        path = "/" if not split.path and is_file_transport(scheme) else split.path
        return cls(scheme, split.netloc, path, MappingProxyType(decode_query(split.query)))

    @classmethod
    def _fallback(cls, url: str) -> StoreReference:
        """``StoreReference::parse`` on text ``parseURL`` refuses (``store-reference.cc:86``), its query split off at the
        first ``?``.

        ``auto`` or nothing is the configured store, and ``daemon`` or ``local`` alone the machine's: each keeps no scheme,
        and its word stays as the path. With parameters, ``daemon`` and ``local`` are the unix and the local store. Text
        with a ``/`` and no ``://`` names the local store at that root, made absolute and percent-encoded. An authority
        that is an IPv6 address without brackets gets its brackets, and a zone id after a bare ``%`` gets its ``%``
        escaped.
        """
        base, _, query = url.partition("?")
        if (error := query_error(query)) is not None:
            raise StoreURLError(f"invalid URI query '{query}': {error}")
        params = MappingProxyType(decode_query(query))
        if base in {"", "auto"}:
            return cls("", "", base, params)
        if base in {"daemon", "local"}:
            return cls({"daemon": "unix", "local": "local"}[base], "", "", params) if params else cls("", "", base, {})
        if "://" not in base and "/" in base:
            # Encoded, as `encodeUrlPath` does: a reader decodes the path, and `%41` in a directory's name stays `%41`.
            return cls("local", "", quote(abs_path(base), safe="/:@"), params)
        scheme, colon, authority = base.partition(":")
        authority = authority.removeprefix("//")
        userinfo, at, host = authority.partition("@")
        if not at:
            userinfo, host = "", authority
        if host.startswith("[") and host.endswith("]"):
            host = host[1:-1]
        address, percent, zone = host.partition("%")
        if not colon or not _is_ipv6(address):
            raise StoreURLError(f"Cannot parse Nix store '{url}'")
        return cls(scheme, f"{userinfo}{at}[{address}{'%25' + zone if percent else ''}]", "", params)


def _is_ipv6(address: str) -> bool:
    try:
        ipaddress.IPv6Address(address)
    except ValueError:
        return False
    return True


class StoreURLError(ValueError):
    """Nix refuses the store URL: ``StoreReference::parse`` throws ``UsageError``."""


def _flag(value: str | None) -> bool | None:
    """Nix's boolean setting: ``true``, ``1``, ``false``, ``0``; ``None`` for anything else."""
    return {None: False, "true": True, "1": True, "false": False, "0": False}.get(value)


def _substituter_settings(ref: StoreReference, known: frozenset[str]) -> dict[str, object] | None:
    """``trusted``, ``priority`` and ``want-mass-query`` from *ref*, or ``None`` for a parameter outside *known* or a bad value."""
    if not set(ref.params) <= known | _SUBSTITUTER_PARAMS:
        return None
    trusted = _flag(ref.params.get("trusted"))
    if trusted is None:
        return None
    settings: dict[str, object] = {"trusted": trusted}
    if (mass := ref.params.get("want-mass-query")) is not None:
        if (want_mass_query := _flag(mass)) is None:
            return None
        settings["want_mass_query"] = want_mass_query
    if (directory := ref.params.get("store")) is not None:
        if not directory.startswith("/"):
            return None
        # Nix canonicalises the setting, so `/nix/store/` is pynixd's own directory and the same store.
        directory = posixpath.normpath(directory)
        if directory != store_dir():
            settings["store_dir"] = directory
    # Unset here: a cache takes its `nix-cache-info` priority, any other store Nix's 0 (`store-api.hh:286`).
    if (priority := ref.params.get("priority")) is not None:
        try:
            settings["priority"] = float(priority)
        except ValueError:
            return None
    return settings


def _name(*parts: str) -> str:
    stripped = (part.strip("/").replace("/", "-").replace(":", "-") for part in parts)
    return "-".join(part for part in stripped if part)[:120]


def _store_dir_part(settings: Mapping[str, object]) -> str:
    return str(settings.get("store_dir") or "")


def _http(ref: StoreReference) -> StoreSpecBase | None:
    settings = _substituter_settings(ref, _BINARY_CACHE_PARAMS)
    if settings is None:
        return None
    url = f"{ref.scheme}://{ref.authority}{ref.path}"
    name = _name(
        "http",
        without_password(ref.authority),
        ref.path,
        _store_dir_part(settings),
        "trusted" if settings["trusted"] else "",
    )
    return HTTPBinaryCacheSpec.model_validate({"store_id": StoreId(name), "url": url, **settings})


def _file(ref: StoreReference) -> StoreSpecBase | None:
    # Nix decodes each segment of the path (`url.cc:194`): `%5B` is a `[` of the directory's name.
    path = Path(unquote(ref.authority + ref.path))
    settings = _substituter_settings(ref, _BINARY_CACHE_PARAMS)
    if settings is None or not path.is_absolute():
        return None
    name = _name("file", str(path), _store_dir_part(settings), "trusted" if settings["trusted"] else "")
    return LocalBinaryCacheSpec.model_validate({"store_id": StoreId(name), "path": path, **settings})


def _unix(ref: StoreReference) -> StoreSpecBase | None:
    settings = _substituter_settings(ref, frozenset({"root"}))
    if settings is None or not ref.path:
        return None
    settings.setdefault("priority", 0.0)
    socket_path, store_path = Path(unquote(ref.path)), Path(ref.params.get("root", "/"))
    name = _name("unix", str(socket_path), str(store_path), "trusted" if settings["trusted"] else "")
    return ExternalUnixStoreSpec.model_validate(
        {"store_id": StoreId(name), "socket_path": socket_path, "store_path": store_path, **settings}
    )


def _local(ref: StoreReference) -> StoreSpecBase | None:
    """Nix's ``LocalStoreConfig`` at a chroot root (``local-fs-store.cc:21``), as a store that only substitutes.

    ``?root=`` wins over the path, as in Nix. With neither, it is the machine's own store, and the daemon answers.
    """
    settings = _substituter_settings(ref, frozenset({"root"}))
    root = ref.params["root"] if "root" in ref.params else unquote(ref.authority + ref.path)
    if settings is None or not root.startswith("/"):
        return None
    settings.setdefault("priority", 0.0)
    store_path = Path(posixpath.normpath(root))
    name = _name("local", str(store_path), "trusted" if settings["trusted"] else "")
    return LocalStoreSubstituterSpec.model_validate({"store_id": StoreId(name), "store_path": store_path, **settings})


def _nixkube_store_request(ref: StoreReference) -> StoreSpecBase | None:
    """nixkube's store-request socket at an absolute path (nixidae/nixidae#1975); priority 0, as any store but a cache."""
    settings = _substituter_settings(ref, frozenset())
    socket_path = unquote(ref.authority + ref.path)
    if settings is None or not socket_path.startswith("/"):
        return None
    settings.setdefault("priority", 0.0)
    name = _name("nixkube-store-request", socket_path, "trusted" if settings["trusted"] else "")
    return NixkubeStoreRequestSpec.model_validate(
        {"store_id": StoreId(name), "socket_path": Path(posixpath.normpath(socket_path)), **settings}
    )


_S3_PARAMS: Final = frozenset({"profile", "region", "scheme", "endpoint", "addressing-style"})
"""What ``S3BinaryCacheStoreConfig`` reads on a read (``s3-binary-cache-store.hh``); ``versionId`` stays with the daemon."""


def _s3(ref: StoreReference) -> StoreSpecBase | None:
    settings = _substituter_settings(ref, _S3_PARAMS | _BINARY_CACHE_PARAMS)
    style = ref.params.get("addressing-style", "auto")
    if settings is None or not ref.authority or style not in ("auto", "path", "virtual"):
        return None
    key = ref.path.strip("/")
    # NIX-DEFECT (#23): `HttpBinaryCacheStore` keys its narinfo disk cache by the reference without parameters
    # (`http-binary-cache-store.cc:76`), so `s3://cache` on two endpoints shares one cache, and a path in one
    # reads as present in the other. pynixd names the store by every parameter that picks the bucket.
    # Lillecarl/nix#406.
    where = (ref.params.get(param, "") for param in ("endpoint", "region", "profile"))
    name = _name("s3", ref.authority, key, *where, _store_dir_part(settings), "trusted" if settings["trusted"] else "")
    spec = S3BinaryCacheSpec.model_validate(
        {
            "store_id": StoreId(name),
            "bucket": ref.authority,
            "key": key,
            "region": ref.params.get("region"),
            "scheme": ref.params.get("scheme"),
            "endpoint": ref.params.get("endpoint"),
            "addressing_style": style,
            "profile": ref.params.get("profile"),
            **settings,
        }
    )
    try:
        spec.url()
    except ValueError:
        # Nix refuses the address when it opens the store, and drops the substituter with a warning.
        return None
    return spec


_SSH_NG_PARAMS: Final = frozenset(
    {"ssh-key", "base64-ssh-public-host-key", "compress", "remote-program", "remote-store"}
)
SSH_NG_CONFIG_FILES: tuple[str, ...] = OPENSSH_CONFIG_FILES
"""The OpenSSH config files an ``ssh-ng://`` substituter reads, as Nix's ``ssh`` does; a test points it elsewhere."""
SSH_NG_CONNECT_TIMEOUT: Final = 10.0
"""A dead host fails a substituter's start in this many seconds, not TCP's two minutes. ``ConnectTimeout`` of the
config files wins, as Nix's ``ssh`` follows it."""
SSH_NG_BUILDER_CONNECT_TIMEOUT: Final = 60.0
"""The same for a builder, which may start on demand or be behind a slow jump host.

NIX-DEVIATION (#27): Nix sets no limit (``SSHMaster::startCommand``, ``ssh.cc:155``), so a host that takes the
connection and says nothing holds a build for as long as it likes. Measure a builder that needs longer and cannot
have ``ConnectTimeout``, to reverse it.
"""


@functools.lru_cache(maxsize=1)
def _nix_sshopts(words: str) -> SSHOptions:
    """``NIX_SSHOPTS``, read once: a service has one value, and one warning for it is enough."""
    try:
        options = ssh_options.parse(words)
    except ValueError as error:
        log.error("nix_sshopts_ignored", error=str(error), hint="write the options in ssh_config")
        return SSHOptions()
    if options.without_effect:
        log.warning("nix_sshopts_without_effect", options=list(options.without_effect))
    return options


def _host_public_key(encoded: str | None) -> str | None:
    """``base64-ssh-public-host-key`` as an OpenSSH key line; :exc:`ValueError` when it has not that shape.

    The shape only: :mod:`asyncssh` parses the key at connect, so the daemon does
    not load it.
    """
    if not encoded:
        return None
    try:
        line = base64.b64decode(encoded, validate=True).decode().strip()
        _, blob, *_ = line.split()
        base64.b64decode(blob, validate=True)
    except (binascii.Error, UnicodeDecodeError) as e:
        raise ValueError(encoded) from e
    return line


@dataclass(frozen=True, slots=True)
class _Authority:
    username: str | None
    host: str
    port: int | None


def _authority(encoded: str) -> _Authority | None:
    """``ParsedURL::Authority::parse`` (``url.cc:22``): the user and the host decoded, in the case they have.

    ``None`` for one that ``checkValidAuthority`` (``ssh.cc:44``) refuses. :func:`urlsplit` lowers the host, and
    ``Host`` of ssh_config matches its case.
    """
    userinfo, at, address = encoded.rpartition("@")
    username = unquote(userinfo.partition(":")[0]) if at else None
    port = urlsplit(f"//{encoded}").port
    host = address[1 : address.index("]")] if address.startswith("[") else address.partition(":")[0]
    host = unquote(host)
    if username == "" or not host or any(part.startswith("-") for part in (username or "", host)):
        return None
    return _Authority(username, host, port)


def _ssh_ng(ref: StoreReference) -> StoreSpecBase | None:
    """Nix's ``SSHStoreConfig`` (``ssh-store.hh``), as a store that only substitutes."""
    settings = _substituter_settings(ref, _SSH_NG_PARAMS)
    compress = _flag(ref.params.get("compress"))
    key = ref.params.get("ssh-key")
    program = ref.params.get("remote-program", "nix-daemon").split()
    if settings is None or compress is None or ref.path not in {"", "/"} or not program:
        return None
    if ref.authority == "localhost":
        # Nix runs the program on this machine with no SSH (`fakeSSH`, `ssh.cc:95`), and so does the daemon.
        return None
    if key is not None and not Path(key).is_absolute():
        return None
    try:
        authority = _authority(ref.authority)
        host_public_key = _host_public_key(ref.params.get("base64-ssh-public-host-key"))
    except ValueError:
        return None
    if authority is None:
        return None
    settings.setdefault("priority", 0.0)
    options = _nix_sshopts(os.environ.get("NIX_SSHOPTS", ""))
    store = ref.params.get("remote-store")
    command = [*program, "--stdio", *(["--store", store] if store else [])]
    spec = SSHSubprocessStoreSpec.model_validate(
        {
            "store_id": StoreId("ssh-ng"),
            "host": authority.host,
            "port": authority.port,
            "username": authority.username,
            # A URL names no host key file. The config files' apply, and OpenSSH's defaults where they name none.
            # NIX-DEVIATION (#27): `SSHMaster::addCommonSSHOpts` (`ssh.cc:95`) sets no `StrictHostKeyChecking`,
            # so a daemon's `ssh`, with no terminal to ask, refuses a host those files do not name. pynixd trusts
            # such a host on first use and refuses a changed key, as OpenSSH's `accept-new`
            # (nixidae/nixidae#1811): a client's builder then works with no step on the daemon's host. The cost
            # is a first dial a machine in the middle can answer. Measure how many such builders a deployment
            # has before it pins them, to reverse it.
            "known_hosts": [],
            "ssh_config": list(SSH_NG_CONFIG_FILES if options.files is None else options.files),
            "ssh_options": list(options.lines),
            "host_public_key": host_public_key,
            "client_keys": [key] if key is not None else [],
            "remote_command": command,
            "expand_program": True,
            "compress": compress,
            "default_connect_timeout": SSH_NG_CONNECT_TIMEOUT,
            "monitor": False,
            "probe": False,
            "no_schedule": True,
            "gc_enabled": False,
            **settings,
        }
    )
    # Two URLs to one host differ in a key or a command; the hash keeps their ids apart.
    digest = hashlib.sha256(repr(spec.reference_key()).encode()).hexdigest()[:8]
    return spec.model_copy(update={"store_id": StoreId(_name("ssh-ng", without_password(ref.authority), digest))})


SCHEMES: Final[Mapping[str, Callable[[StoreReference], StoreSpecBase | None]]] = MappingProxyType(
    {
        "http": _http,
        "https": _http,
        "file": _file,
        "unix": _unix,
        "local": _local,
        "nixkube-store-request": _nixkube_store_request,
        "ssh-ng": _ssh_ng,
        "s3": _s3,
    }
)
"""Each scheme pynixd opens a store for. Any other stays with the daemon."""


def spec_for(url: str) -> StoreSpecBase | None:
    """The spec *url* opens, its :attr:`store_id` derived from the URL; ``None`` when the daemon answers for it.

    Pure: it reads no file and opens nothing, so a caller may use it only to
    compare :meth:`reference_key`\\ s.
    """
    base = url.partition("?")[0]
    if "://" not in base and "/" in base and not base.startswith("/"):
        # Nix makes a relative path absolute against its own working directory, which pynixd does not share.
        return None
    try:
        ref = StoreReference.parse(url)
    except StoreURLError:
        # Nix refuses it; the daemon answers in its words.
        return None
    factory = SCHEMES.get(ref.scheme)
    return None if factory is None else factory(ref)


def reference_key(url: str) -> object | None:
    """The :meth:`reference_key` of the store *url* opens, or ``None`` when the daemon answers for it."""
    spec = spec_for(url)
    return None if spec is None else spec.reference_key()


def is_own_cache(url: str, settings: PynixdSettings) -> bool:
    """Whether *url* is this pynixd's own HTTP cache.

    A node's nix.conf can list it, for Nix. As a substituter of pynixd, a
    narinfo miss there asks pynixd itself, joins the race it is part of, and
    waits on itself. With a 2 s :attr:`substitution_query_timeout` that cost 2 s on
    every new local build on dynhetz, 675 timeouts in 30 minutes
    (nixidae/nixidae#1125); with none, it never ends.
    """
    split = split_url(url)
    port = settings.http_port if split.scheme.lower() == "http" else settings.https_port
    if port is None or split.port != port:
        return False
    host = split.hostname or ""
    return host in _LOOPBACK_HOSTS or (bool(settings.http_host) and host == settings.http_host)


def substituter_spec(url: str, settings: PynixdSettings, *, prefix: str = "") -> StoreSpecBase | None:
    """The spec of a backend for the substituter *url*, or ``None`` when the daemon answers for it.

    ``None`` also for this pynixd's own cache, and for a ``file://`` directory
    pynixd cannot read: the daemon may read it.
    """
    spec = spec_for(url)
    if spec is None:
        return None
    if is_own_cache(url, settings):
        log.info("substituter_is_own_cache", url=display_url(url))
        return None
    if isinstance(spec, LocalBinaryCacheSpec) and not os.access(spec.path, os.R_OK | os.X_OK):
        log.info("substituter_unreadable", url=display_url(url))
        return None
    # The daemon's settings, as `PynixdSettings.to_stores` gives a configured store: `ssh_known_hosts_file` among them.
    update: dict[str, object] = {"settings": settings}
    if prefix:
        update["store_id"] = StoreId(f"{prefix}{spec.store_id}")
    return spec.model_copy(update=update)
