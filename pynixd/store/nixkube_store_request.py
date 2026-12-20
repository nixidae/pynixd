"""nixkube's store-request socket as a substituter: `nixkube-store-request://<socket>`. nixidae/nixidae#1975.

A pod that nixkube gives a pod store (a libkrun guest's worker pod) asks the node's nixkube for paths through a Unix
socket (nixidae/nixidae#1970). nixkube substitutes the closure into the node's store, binds each path into the pod's
`/nix/store`, and answers with the closure's `nix-store --dump-db` registration. Inside the guest that `/nix/store`
is the lower layer of an overlay, so each path's files are already at their place: a substitution only registers
them (`InPlaceStore`). A normal import deletes the path first, and on the overlay that delete writes a whiteout over
the shared copy.

The query is the request: nixkube adds the closure before it answers. A request is idempotent, so a second query
costs a round trip and adds nothing. Nothing may look up a path in the guest before the request: the overlay keeps
a negative lookup.

The registration carries no signatures. A guest whose `require-sigs` is on needs the URL's `?trusted=1`: the socket
is the node's, which runs the guest.
"""

from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING, Any, Final

import anyio
import structlog
from anyio.streams.buffered import BufferedByteReceiveStream

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time

from ..exceptions import BackendError, OpNotImplementedError
from ..serde import StorePath
from . import wire_adapter
from .abilities import InPlaceStore

if TYPE_CHECKING:
    from collections.abc import Iterable

    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.drv_parser import Derivation

    from ..config import NixkubeStoreRequestSpec
    from ..connection import Connection

log = structlog.get_logger(__name__)

MAX_ANSWER: Final = 64 << 20
"""The longest answer line read: nixkube's own client takes the same."""


class RegistrationError(ValueError):
    """Text that is not `nix-store --dump-db` output."""


def parse_registration(text: str, registered: int) -> list[ValidPathInfo]:
    """The path infos of `Store::makeValidityRegistration` text with hashes and derivers (`store-api.cc:804`).

    Each path is seven or more lines: the path, the NAR hash in base 16, the NAR size, the deriver (an empty line for
    none), the number of references, and each reference. The registration has no signature, content address or
    time, so each info gets none, none and *registered*.
    """
    lines = text.split("\n")
    infos: list[ValidPathInfo] = []
    at = 0

    def take() -> str:
        nonlocal at
        if at >= len(lines):
            raise RegistrationError("the registration ends inside a path")
        line = lines[at]
        at += 1
        return line

    while at < len(lines) and lines[at]:
        path = take()
        nar_hash = take()
        size, deriver, count = take(), take(), take()
        if not (size.isdigit() and count.isdigit()):
            raise RegistrationError(f"the registration of {path} has no size or reference count")
        references = {StorePath(path=take()) for _ in range(int(count))}
        infos.append(
            ValidPathInfo(
                path=StorePath(path=path),
                info=UnkeyedValidPathInfo(
                    deriver=StorePath(path=deriver) if deriver else None,
                    nar_hash=NARHash(hash=nar_hash),
                    references=references,
                    registration_time=Time(ts=registered),
                    nar_size=int(size),
                    ultimate=False,
                    sigs=set(),
                    ca=ContentAddress(value=""),
                ),
            )
        )
    if any(lines[at:]):
        raise RegistrationError(f"the registration has text after its last path: {lines[at]!r}")
    return infos


class NixkubeStoreRequest(InPlaceStore):
    """A substituter that asks nixkube for each path, and whose files nixkube puts in place."""

    def __init__(self, spec: NixkubeStoreRequestSpec) -> None:
        super().__init__(spec)
        self.socket_path = spec.socket_path
        self._infos: dict[StorePath, ValidPathInfo] = {}
        """Every info an answer gave. A path nixkube added stays for the pod's life, and so does its info."""

    def human_readable_uri(self) -> str:
        return f"nixkube-store-request://{self.socket_path}"

    async def start(self, sync_paths: bool = True) -> None:
        self._started = True

    async def close(self) -> None:
        self._started = False

    async def create_conn(self) -> Connection:
        raise OpNotImplementedError(f"{type(self).__name__} does not use daemon wire connections")

    async def call(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        raise_on_error: bool = False,
        skip_probe: bool = False,
    ) -> Any:  # noqa: ANN401 -- Store.call's signature
        raise OpNotImplementedError(f"{type(self).__name__} cannot call {type(request).__name__}")

    async def execute(
        self,
        request: WireRequest,
        suppress_last: bool = False,
        skip_probe: bool = False,
    ) -> Any:  # noqa: ANN401 -- Store.execute's signature
        return await wire_adapter.execute(self, request)

    async def read_derivation(self, drv_store_path: StorePath | str) -> Derivation | None:
        return None

    async def request(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        """Ask nixkube for *paths*; the infos of their closure, which nixkube has put in place."""
        line = json.dumps({"paths": [str(path) for path in paths]}) + "\n"
        try:
            async with await anyio.connect_unix(self.socket_path) as stream:
                await stream.send(line.encode())
                answer = await BufferedByteReceiveStream(stream).receive_until(b"\n", MAX_ANSWER)
        except (OSError, anyio.EndOfStream, anyio.IncompleteRead, anyio.DelimiterNotFound) as error:
            raise BackendError(f"store {self.store_id}: no answer from {self.socket_path}: {error}") from error
        value = json.loads(answer)
        if "error" in value:
            raise BackendError(f"store {self.store_id}: nixkube refused the request: {value['error']}")
        try:
            infos = parse_registration(str(value["registration"]), int(time.time()))
        except (KeyError, RegistrationError) as error:
            raise BackendError(f"store {self.store_id}: nixkube's answer has no registration: {error}") from error
        for info in infos:
            self._infos[info.path] = info
        return infos

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None:
        if path not in self._infos:
            await self.request([path])
        return self._infos.get(path)

    async def is_valid_path(self, path: StorePath) -> bool:
        return await self.query_path_info(path) is not None

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        """The ones of *paths* nixkube substitutes, one request each: one path it cannot fails a request whole."""
        del substitute
        valid: set[StorePath] = set()
        for path in paths:
            try:
                if await self.is_valid_path(path):
                    valid.add(path)
            except BackendError:
                log.warning("store_request_query_failed", store_id=self.store_id, path=str(path), exc_info=True)
        return valid

    async def query_path_from_hash_part(self, hash_part: str) -> StorePath | None:
        """A request names whole paths, so a hash part finds only a path an answer already gave."""
        return next((path for path in self._infos if path.hash_part() == hash_part), None)

    async def closure_infos(self, path: StorePath) -> list[ValidPathInfo]:
        """*path*'s closure from the answers; one request when an answer lacks a path of it."""
        closure: dict[StorePath, ValidPathInfo] = {}
        pending = [path]
        while pending:
            current = pending.pop()
            if current in closure:
                continue
            info = self._infos.get(current)
            if info is None:
                await self.request([path])
                info = self._infos.get(current)
                if info is None:
                    raise BackendError(f"store {self.store_id}: nixkube's answer for {path} lacks {current}")
            closure[current] = info
            pending.extend(info.info.references)
        return list(closure.values())
