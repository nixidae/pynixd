"""The instance's `secret-key-files`: what signs the outputs pulled from builders and what an admin adds."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

import anyio.to_thread
import structlog

from nix_daemon_protocol.signature import Signature
from pynixd_store.errors import PynixdError
from pynixd_store.signing import hash_keyed_realisation_fingerprint, read_secret_keys, sign_path_info
from pynixd_store.store_path import StorePath

from .daemon_extensions.sign_path_info import SignPathInfoRequest, SignPathInfoResponse
from .session import detached

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping

    from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
    from nix_daemon_protocol.realisation import Realisation
    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from .connection import Connection

log = structlog.get_logger(__name__)


class SignedStore(Protocol):
    """The store the signer signs for: it reads a path's info and takes signatures for it."""

    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None: ...
    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None: ...


class SigningDaemon(Protocol):
    """A daemon that signs with its own keys: pynixd's SignPathInfo (op 107)."""

    async def op_sign_path_info(
        self, request: SignPathInfoRequest, suppress_last: bool = False, conn: Connection | None = None
    ) -> SignPathInfoResponse: ...


class Signer:
    """Signs paths of the served store with the instance's `secret-key-files`.

    The keys are read on each call, so a key file that cannot be read fails the
    signing that needs it, as it fails a local build. A session cannot name the
    keys: they are the store's settings, never a client's.
    """

    def __init__(
        self,
        store: SignedStore,
        key_files: Callable[[], Awaitable[Iterable[str]]],
        *,
        sign_added_paths: bool,
        daemon: SigningDaemon | None = None,
    ) -> None:
        self.store = store
        self._key_files = key_files
        self.sign_added_paths = sign_added_paths
        """Whether what an admin adds is signed (`PynixdSettings.sign_added_paths`)."""
        self.daemon = daemon
        """The daemon that signs an AddToStore (op 7) on its own connection, or `None`: these keys sign it."""

    async def sign(
        self, paths: Iterable[StorePath | str], *, expected: Mapping[str, UnkeyedValidPathInfo | None] | None = None
    ) -> None:
        """Sign each valid path with each key; no key signs nothing.

        With *expected*, a path whose stored NAR hash or references differ stays unsigned.
        """
        keys = await anyio.to_thread.run_sync(read_secret_keys, await self._key_files())
        if not keys:
            return
        for path in paths:
            info = await self._info(path)
            if info is None:
                raise PynixdError(f"path '{path}' is not valid, so pynixd cannot sign it")
            want = (expected or {}).get(str(path))
            if want is not None and (
                info.info.nar_hash != want.nar_hash
                or {str(ref) for ref in info.info.references} != {str(ref) for ref in want.references}
            ):
                log.warning("sign_skipped_other_content", path=str(path))
                continue
            await self.store.add_signatures(info.path, {Signature(sign_path_info(key, info)) for key in keys})

    async def sign_realisations(
        self, realisations: Iterable[Realisation], key_files: Iterable[str] | None = None
    ) -> list[Realisation]:
        """Each hash-keyed realisation with a signature of each key: Nix 2.34's `signRealisation`.

        It signs with the worker's `secret-key-files`, which a trusted client's override replaces: *key_files*.
        """
        files = await self._key_files() if key_files is None else key_files
        keys = await anyio.to_thread.run_sync(read_secret_keys, files)
        signed = []
        for realisation in realisations:
            if realisation.out_path is None:
                signed.append(realisation)
                continue
            fingerprint = hash_keyed_realisation_fingerprint(
                realisation.id.drv_hash, realisation.id.output_name, StorePath(str(realisation.out_path)).name
            )
            signatures = [*realisation.signatures, *(Signature(key.sign_fingerprint(fingerprint)) for key in keys)]
            signed.append(realisation.model_copy(update={"signatures": signatures}))
        return signed

    async def _info(self, path: StorePath | str) -> ValidPathInfo | None:
        """The stored info of *path*: pynixd's own lookup, which the client neither sees nor configures."""
        with detached():
            return await self.store.query_path_info(StorePath(str(path)))

    async def sign_pulled(self, out_paths: Iterable[StorePath], /) -> None:
        """Sign the outputs of a build on another store.

        NIX-DIVERGENCE: Nix copies a hook build's outputs back unsigned
        (`build-remote.cc:432`). pynixd fronts its builders, so a client that
        trusts pynixd's key trusts what they built too.
        """
        await self.sign(out_paths)

    async def sign_added(self, sent: Mapping[str, UnkeyedValidPathInfo | None]) -> None:
        """Sign what an admin added, when `sign_added_paths` is on.

        *sent* maps each path to the info the admin sent, or `None` for a
        content-addressed add, whose path fixes its content. A path already
        valid is skipped unread, so a stored NAR hash or reference set that
        differs is someone else's, and stays unsigned: the signature covers both.
        One that matches is signed: an admin's `AddToStoreNar` of a valid path
        is how a path that an untrusted client added gets this store's
        signature (ekn's `storecheck.resend_unsigned`; `nix copy` skips a valid path).

        NIX-DEVIATION (#27): Nix signs build outputs alone (`derivation-builder.cc:1605`),
        and its add of a valid path changes nothing (`LocalStore::addToStore`,
        `local-store.cc:1046`). A store that others build in hands back what its
        admins pushed too, and a client that trusts only this store's key refuses
        it unsigned: on sg1 on 2026-11-28 one path of a node environment's 371
        had no signature, and no node took it. The caller checks the role: an
        untrusted client's path carries no attestation of pynixd's key
        (nixidae/nixidae#1009). Off unless `sign_added_paths` is set. To reverse
        it, show a client that trusts this store's key and must not trust what
        its admins add.
        """
        if self.sign_added_paths:
            await self.sign(sent.keys(), expected=sent)

    async def sign_info(self, info: ValidPathInfo, conn: Connection | None) -> ValidPathInfo:
        """Sign what an AddToStore (op 7) added, and answer the signed info.

        The daemon signs when there is one, over *conn* when the add held one. Else these keys sign.
        nixidae/nixidae#1742.
        """
        if self.daemon is not None:
            response = await self.daemon.op_sign_path_info(SignPathInfoRequest(info=info), conn=conn)
            return response.info
        await self.sign([info.path])
        signed = await self._info(info.path)
        if signed is None:
            raise PynixdError(f"path '{info.path}' is not valid, so pynixd cannot sign it")
        return signed
