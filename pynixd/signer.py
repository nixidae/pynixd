"""The instance's ``secret-key-files``: what signs the outputs pulled from builders and what an admin adds."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

import anyio.to_thread
import structlog

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.signature import Signature
from pynixd_store.errors import PynixdError
from pynixd_store.signing import (
    hash_keyed_realisation_fingerprint,
    read_secret_keys,
    sign_path_info,
    trace_fingerprint,
)
from pynixd_store.store_path import StorePath

from .session import detached
from .trace_signing import sign_the_build_trace

if TYPE_CHECKING:
    from collections import Counter
    from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping

    from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
    from nix_daemon_protocol.realisation import Realisation
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.signing import SecretKey

    from .trace_signing import TraceStore, Verdict
    from .unvouched import UnvouchedPaths

log = structlog.get_logger(__name__)


class SignedStore(Protocol):
    """The store the signer signs for: it reads a path's info and takes signatures for it."""

    @property
    def features(self) -> Collection[str]: ...
    async def query_path_info(self, path: StorePath) -> ValidPathInfo | None: ...
    async def add_signatures(self, path: StorePath, sigs: Iterable[Signature]) -> None: ...


class Signer:
    """Signs paths of the served store with the instance's ``secret-key-files``.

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
        unvouched: UnvouchedPaths | None = None,
        build_trace: TraceStore | None = None,
    ) -> None:
        self.store = store
        self._key_files = key_files
        self.sign_added_paths = sign_added_paths
        """Whether what an admin adds is signed (:attr:`~PynixdSettings.sign_added_paths`)."""
        self._unvouched = unvouched
        self._build_trace = build_trace

    async def keys(self) -> list[SecretKey]:
        """The keys as their files hold them now."""
        return await anyio.to_thread.run_sync(read_secret_keys, await self._key_files())

    async def sign(
        self, paths: Iterable[StorePath | str], *, expected: Mapping[str, UnkeyedValidPathInfo | None] | None = None
    ) -> None:
        """Sign each valid path with each key; no key signs nothing.

        With *expected*, a path whose stored NAR hash or references differ stays unsigned.
        """
        keys = await self.keys()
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
        """Each hash-keyed realisation with a signature of each key: Nix 2.34's ``signRealisation``.

        It signs with the worker's ``secret-key-files``, which a trusted client's override replaces: *key_files*. Not one
        whose path pynixd does not answer for: the request that asks may have joined the build of another one, which had a plugin.
        """

        def fingerprint(realisation: Realisation, out_name: str) -> str:
            return hash_keyed_realisation_fingerprint(realisation.id.drv_hash, realisation.id.output_name, out_name)

        return await self._signed(
            realisations, await self._key_files() if key_files is None else key_files, fingerprint
        )

    async def sign_built(self, realisations: Iterable[Realisation], drv_path: StorePath) -> list[Realisation]:
        """Each output of *drv_path* that another store built for pynixd, signed in the shape that this store keeps.

        Nix signs the realisations of its own builds (``derivation-builder-impl.cc:706`` of 2.36), and here the builders are
        pynixd's. Not with a client's keys: clients share a build.
        """
        by_path = FEATURE_REALISATION_WITH_PATH in self.store.features

        def fingerprint(realisation: Realisation, out_name: str) -> str:
            drv_key = drv_path.name if by_path else realisation.id.drv_hash
            return trace_fingerprint(drv_key, realisation.id.output_name, out_name, by_path=by_path)

        return await self._signed(realisations, await self._key_files(), fingerprint)

    async def sign_recorded(
        self, *, unproven_after: int | None, dry_run: bool, progress: Callable[[int], Awaitable[None]]
    ) -> Counter[Verdict]:
        """Sign the build-trace entries that the store has already: :func:`~pynixd.trace_signing.sign_the_build_trace`."""
        if self._build_trace is None or self._unvouched is None:
            raise PynixdError("pynixd does not manage this store, so it has no build trace to sign")
        try:
            keys = await self.keys()
        except (OSError, ValueError) as exc:
            raise PynixdError(f"cannot read a key of 'secret-key-files': {exc}") from exc
        if not keys:
            raise PynixdError("'secret-key-files' names no key, so there is nothing to sign with")
        names = [key.name for key in keys]
        log.info("build_trace_signing", keys=names, unproven_after=unproven_after, dry_run=dry_run)
        counts = await sign_the_build_trace(
            self._build_trace,
            keys,
            self._unvouched.among,
            by_path=FEATURE_REALISATION_WITH_PATH in self.store.features,
            unproven_after=unproven_after,
            dry_run=dry_run,
            progress=progress,
        )
        log.info(
            "build_trace_signed",
            keys=names,
            dry_run=dry_run,
            **{verdict.value: count for verdict, count in counts.items()},
        )
        return counts

    async def _signed(
        self,
        realisations: Iterable[Realisation],
        key_files: Iterable[str],
        fingerprint: Callable[[Realisation, str], str],
    ) -> list[Realisation]:
        keys = await anyio.to_thread.run_sync(read_secret_keys, key_files)
        signed = []
        realisations = list(realisations)
        paths = {
            StorePath(str(each.out_path)).with_store_prefix() for each in realisations if each.out_path is not None
        }
        unvouched = set[StorePath]() if self._unvouched is None else await self._unvouched.among(paths)
        for realisation in realisations:
            if realisation.out_path is None or StorePath(str(realisation.out_path)).with_store_prefix() in unvouched:
                signed.append(realisation)
                continue
            text = fingerprint(realisation, StorePath(str(realisation.out_path)).name)
            signatures = [*realisation.signatures, *(Signature(key.sign_fingerprint(text)) for key in keys)]
            signed.append(realisation.model_copy(update={"signatures": signatures}))
        return signed

    async def _info(self, path: StorePath | str) -> ValidPathInfo | None:
        """The stored info of *path*: pynixd's own lookup, which the client neither sees nor configures."""
        with detached():
            return await self.store.query_path_info(StorePath(str(path)))

    async def sign_pulled(
        self, out_paths: Iterable[StorePath], /, *, expected: Mapping[str, UnkeyedValidPathInfo | None] | None = None
    ) -> None:
        """Sign the outputs of a build on another store; *expected* as in :meth:`sign`.

        NIX-DIVERGENCE: Nix copies a hook build's outputs back unsigned
        (``build-remote.cc:432``). pynixd fronts its builders, so a client that
        trusts pynixd's key trusts what they built too.
        """
        await self.sign(out_paths, expected=expected)

    async def sign_added(self, sent: Mapping[str, UnkeyedValidPathInfo | None]) -> None:
        """Sign what an admin added, when :attr:`~Signer.sign_added_paths` is on.

        *sent* maps each path to the info the admin sent, or ``None`` for a
        content-addressed add, whose path fixes its content. A path already
        valid is skipped unread, so a stored NAR hash or reference set that
        differs is someone else's, and stays unsigned: the signature covers both.
        One that matches is signed: an admin's ``AddToStoreNar`` of a valid path
        is how a path that an untrusted client added gets this store's
        signature (ekn's ``storecheck.resend_unsigned``; ``nix copy`` skips a valid path).

        NIX-DEVIATION (#27): Nix signs build outputs alone (``derivation-builder.cc:1605``),
        and its add of a valid path changes nothing (``LocalStore::addToStore``,
        ``local-store.cc:1046``). A store that others build in hands back what its
        admins pushed too, and a client that trusts only this store's key refuses
        it unsigned: on sg1 on 2026-11-28 one path of a node environment's 371
        had no signature, and no node took it. The caller checks the role: an
        untrusted client's path carries no attestation of pynixd's key
        (nixidae/nixidae#1009). Off unless :attr:`~Signer.sign_added_paths` is set. To reverse
        it, show a client that trusts this store's key and must not trust what
        its admins add.
        """
        if self.sign_added_paths:
            await self.sign(sent.keys(), expected=sent)

    async def sign_info(self, info: ValidPathInfo) -> ValidPathInfo:
        """Sign what an AddToStore (op 7) added with these keys, and answer the signed info.

        These keys sign on the daemon's route too: a plain Nix daemon has no SignPathInfo (op 107), and
        :meth:`DaemonStore.op_sign_path_info` holds no key of its own (nixidae/nixidae#1742).
        """
        await self.sign([info.path])
        signed = await self._info(info.path)
        if signed is None:
            raise PynixdError(f"path '{info.path}' is not valid, so pynixd cannot sign it")
        return signed
