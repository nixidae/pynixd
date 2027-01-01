"""Sign the entries of the build trace that a store has already: ``pynixd sign-build-trace``.

pynixd signs an entry when it records the build (:meth:`Signer.sign_built <pynixd.signer.Signer.sign_built>`), and
``nix store sign`` signs paths and never entries. So this is the way for the entries of before the store had a key.

A signature of the output path says that this store answers for the path, and not which derivation made it. pynixd leaves
some entries of signed paths unsigned on purpose (:func:`~pynixd.execution.signable_entries`), and a trusted client can
record any entry. So an entry whose derivation does not name the output itself is signed only when the operator asks.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import replace
from enum import StrEnum
from itertools import batched
from typing import TYPE_CHECKING, Final, Protocol

import anyio.to_thread

from nix_daemon_protocol.signature import Signature
from pynixd_store.signing import PublicKey, fingerprint, trace_fingerprint, verified
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.register import TraceEntry
    from pynixd_store.signing import SecretKey

_PAGE: Final = 200
"""The entries of one read. The loop makes an object of each output path, which took 6 ms for 500 with 5 references each."""
_AT_ONCE: Final = 100
"""The entries of one transaction: SQLite has one writer, and a build that ends waits for it."""


class Verdict(StrEnum):
    """What the command does with one entry. Each value is a field of the answer."""

    SIGNED = "signed"
    ALREADY_SIGNED = "already_signed"
    PATH_GONE = "path_gone"
    UNVOUCHED = "unvouched"
    PATH_NOT_SIGNED = "path_not_signed"
    UNPROVEN = "unproven"
    """The output has a signature of this store, and the derivation does not name it: only the operator can know."""
    CHANGED = "changed"
    """Another process deleted the entry, or recorded another path in it, before the signature got there."""


class TraceStore(Protocol):
    """The part of :class:`~pynixd_store.engine.StoreEngine` that this reads and writes."""

    async def build_trace_after(self, row: int, limit: int, *, by_path: bool) -> list[TraceEntry]: ...
    async def sign_build_trace(self, signed: Sequence[TraceEntry], *, by_path: bool) -> int: ...
    async def query_path_infos(self, paths: Iterable[str]) -> list[ValidPathInfo]: ...
    async def query_derivation_output_maps(self, drv_paths: Iterable[str]) -> dict[StorePath, dict[str, StorePath]]: ...


def _signed_by(text: str, signatures: Iterable[Signature | str], key: PublicKey) -> bool:
    """Whether *key* made one of *signatures* over *text*. Another signature that is malformed hides no good one."""
    for signature in signatures:
        try:
            if verified(text.encode(), [Signature(signature)], {key.name: key}):
                return True
        except ValueError:
            continue
    return False


def judge(
    entry: TraceEntry,
    info: ValidPathInfo | None,
    *,
    unvouched: bool,
    proven: bool,
    keys: Sequence[SecretKey],
    by_path: bool,
) -> tuple[Verdict, TraceEntry]:
    """What to do with *entry*, and the entry with the signatures that it lacks.

    *info* is the output path as the store has it, or ``None`` when it is not valid. *proven*: the derivation names it, or
    the operator vouches for it.
    """
    text = trace_fingerprint(entry.drv_key, entry.output_name, StorePath(entry.out_path).name, by_path=by_path)
    public = {key: PublicKey(key.name, key.public_key_bytes) for key in keys}
    missing = [key for key in keys if not _signed_by(text, entry.signatures, public[key])]
    if not missing:
        return Verdict.ALREADY_SIGNED, entry
    if info is None:
        return Verdict.PATH_GONE, entry
    if unvouched:
        return Verdict.UNVOUCHED, entry
    path = info.info
    # A size of 0 is a size that nobody knows, and Nix makes no fingerprint of it (`path-info.cc:48`).
    described = fingerprint(info.path, path.nar_hash, path.nar_size, path.references) if path.nar_size else None
    if described is None or not any(_signed_by(described, path.sigs, key) for key in public.values()):
        return Verdict.PATH_NOT_SIGNED, entry
    if not proven:
        return Verdict.UNPROVEN, entry
    return Verdict.SIGNED, replace(entry, signatures=tuple(key.sign_fingerprint(text) for key in missing))


async def sign_the_build_trace(
    store: TraceStore,
    keys: Sequence[SecretKey],
    unvouched_among: Callable[[Collection[StorePath]], Awaitable[set[StorePath]]],
    *,
    by_path: bool,
    unproven_after: int | None,
    dry_run: bool,
    progress: Callable[[int], Awaitable[None]],
) -> Counter[Verdict]:
    """Sign each entry whose output path one of *keys* signed; how many entries got each verdict.

    With *unproven_after*, also those with a higher id whose derivation does not name the output. Only the store's own table: an entry that a
    store under it or a seed has is not looked at. A stop in the middle keeps what is signed, and the next run signs the rest.
    """
    counts = Counter[Verdict]()
    row = 0
    while page := await store.build_trace_after(row, _PAGE, by_path=by_path):
        row = max(entry.row for entry in page)
        infos = {str(info.path): info for info in await store.query_path_infos({entry.out_path for entry in page})}
        unvouched = {str(path) for path in await unvouched_among([StorePath(path) for path in infos])}
        named = await _named_by_their_derivation(store, page) if by_path else set[int]()

        def judged(
            page: Sequence[TraceEntry] = page,
            infos: Mapping[str, ValidPathInfo] = infos,
            unvouched: Collection[str] = unvouched,
            named: Collection[int] = named,
        ) -> list[tuple[Verdict, TraceEntry]]:
            return [
                judge(
                    entry,
                    infos.get(entry.out_path),
                    unvouched=entry.out_path in unvouched,
                    proven=entry.row in named or (unproven_after is not None and entry.row > unproven_after),
                    keys=keys,
                    by_path=by_path,
                )
                for entry in page
            ]

        verdicts = await anyio.to_thread.run_sync(judged)
        counts.update(verdict for verdict, _ in verdicts)
        if not dry_run:
            signed = (entry for verdict, entry in verdicts if verdict is Verdict.SIGNED)
            for batch in batched(signed, _AT_ONCE, strict=False):
                changed = len(batch) - await store.sign_build_trace(batch, by_path=by_path)
                counts[Verdict.SIGNED] -= changed
                counts[Verdict.CHANGED] += changed
        await progress(counts.total())
    return +counts  # Without the verdicts that no entry got.


async def _named_by_their_derivation(store: TraceStore, page: Sequence[TraceEntry]) -> set[int]:
    """The rows of *page* whose derivation the store has, and which names the output path itself.

    Not one of a table that is keyed by the hash of the derivation: a hash leads to no derivation.
    """
    derivations = {str(StorePath(entry.drv_key).with_store_prefix()) for entry in page}
    maps = await store.query_derivation_output_maps(derivations)
    named = {(path.name, output): str(out) for path, outputs in maps.items() for output, out in outputs.items()}
    return {entry.row for entry in page if named.get((entry.drv_key, entry.output_name)) == entry.out_path}
