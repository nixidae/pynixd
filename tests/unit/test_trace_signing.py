"""`pynixd sign-build-trace` signs the entries that a store recorded before it had a key."""

from __future__ import annotations

import argparse
import contextlib
import json
import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.signature import Signature
from pynixd import trace_signing
from pynixd.cli import sign_build_trace as cli
from pynixd.daemon_extensions.pynixd_sign_build_trace import PynixdSignBuildTraceRequest, PynixdSignBuildTraceResponse
from pynixd.exceptions import BackendError
from pynixd.handlers.pynixd_sign_build_trace import PynixdSignBuildTraceHandler
from pynixd.serde import DrvOutput, Realisation
from pynixd.serde.auth import Role
from pynixd.serde.context import ReadContext, WriteContext
from pynixd.signer import Signer
from pynixd.trace_signing import Verdict, sign_the_build_trace
from pynixd.unvouched import UnvouchedPaths
from pynixd.wire import BytesReader, BytesWriter
from pynixd_store import register
from pynixd_store.create_store import CA_SCHEMA_2_34, SCHEMA
from pynixd_store.held_by_tables import UNVOUCHED
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.signing import SecretKey, fingerprint
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Collection, Iterable, Sequence
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.register import TraceEntry

KEY = SecretKey.generate("store-1")
SECOND = SecretKey.generate("store-2")
STRANGER = SecretKey.generate("store-1")
"""Another key with the name of the store's."""
NAR_HASH = bytes([0x11]) * 32


def _path(name: str) -> str:
    return f"/nix/store/{name[0] * 32}-{name}"


def _drv(name: str, *, by_path: bool = True) -> str:
    return f"{name[0] * 32}-{name}.drv" if by_path else f"sha256:{name[0].encode().hex() * 32}"


def _registration(path: str, **given: Any) -> register.Registration:
    fields: dict[str, Any] = {
        "path": path,
        "nar_hash": NAR_HASH,
        "registration_time": 1_700_000_000,
        "deriver": None,
        "nar_size": 100,
        "ultimate": False,
        "sigs": (),
        "ca": None,
        "references": frozenset(),
        "derivation_outputs": {},
        "provenance": None,
    }
    return register.Registration(**fields | given)


async def _valid(db: LocalStoreDB, name: str, *signers: SecretKey, ca: str | None = None, size: int = 100) -> None:
    """The path *name*, signed by *signers*."""
    await db.nix.register_valid_paths([_registration(_path(name), ca=ca, nar_size=size)])
    [info] = await db.nix.path_infos([_path(name)])
    text = fingerprint(info.path, info.info.nar_hash, info.info.nar_size, info.info.references)
    if signers:
        await db.nix.add_signatures(_path(name), [Signature(key.sign_fingerprint(text)) for key in signers])


async def _derivation(db: LocalStoreDB, name: str, output: str = "out", made: str | None = None) -> None:
    """The derivation of *name*, which names its output itself: the path *made*, else the one of its entry."""
    await db.nix.register_valid_paths(
        [_registration(f"/nix/store/{_drv(name)}", derivation_outputs={output: _path(made or name)})]
    )


async def _entry(db: LocalStoreDB, name: str, *signatures: str, by_path: bool = True) -> None:
    await db.nix.register_drv_output(
        _drv(name, by_path=by_path), "out", _path(name), [Signature(each) for each in signatures], by_path=by_path
    )


async def _expected(tmp_path: Path, name: str, *keys: SecretKey, by_path: bool = True) -> list[str]:
    """What the signer writes for a new build of *name*."""
    files = [tmp_path / key.name for key in keys]
    for key, file in zip(keys, files, strict=True):
        file.write_text(key.to_string())

    async def key_files() -> list[str]:
        return [str(file) for file in files]

    store = SimpleNamespace(features={FEATURE_REALISATION_WITH_PATH} if by_path else set())
    new = Realisation(id=DrvOutput(f"{_drv(name, by_path=False)}!out"), out_path=StorePath(_path(name)))
    signer = Signer(cast("Any", store), key_files, sign_added_paths=False)
    [signed] = await signer.sign_built([new], StorePath(f"/nix/store/{_drv(name)}"))
    return [str(each) for each in signed.signatures]


async def _signatures(db: LocalStoreDB, *, by_path: bool = True) -> dict[str, tuple[str, ...]]:
    return {entry.drv_key: entry.signatures for entry in await db.nix.traces_after(0, 10_000, by_path=by_path)}


@dataclass
class _Store:
    """The engine's part of it, over a database alone."""

    db: LocalStoreDB

    async def build_trace_after(self, row: int, limit: int, *, by_path: bool) -> list[TraceEntry]:
        return await self.db.nix.traces_after(row, limit, by_path=by_path)

    async def sign_build_trace(self, signed: Sequence[TraceEntry], *, by_path: bool) -> int:
        return await self.db.nix.sign_traces(signed, by_path=by_path)

    async def query_path_infos(self, paths: Iterable[str]) -> list[ValidPathInfo]:
        return await self.db.nix.path_infos(paths)

    async def query_derivation_output_maps(self, drv_paths: Iterable[str]) -> dict[StorePath, dict[str, StorePath]]:
        return await self.db.nix.derivation_output_maps(drv_paths)


async def _progress(done: int) -> None:
    del done


async def _sign(
    db: LocalStoreDB,
    *keys: SecretKey,
    store: _Store | None = None,
    unvouched: Collection[str] = (),
    by_path: bool = True,
    unproven_after: int | None = 0,
    dry_run: bool = False,
) -> Counter[Verdict]:
    async def among(paths: Collection[StorePath]) -> set[StorePath]:
        return {path for path in paths if str(path) in unvouched}

    return await sign_the_build_trace(
        store or _Store(db),
        keys or (KEY,),
        among,
        by_path=by_path,
        unproven_after=unproven_after,
        dry_run=dry_run,
        progress=_progress,
    )


async def test_an_old_entry_gets_what_a_new_one_gets(store_db: LocalStoreDB, tmp_path: Path) -> None:
    await _valid(store_db, "made", KEY)
    await _entry(store_db, "made")

    assert await _sign(store_db) == {Verdict.SIGNED: 1}
    assert await _signatures(store_db) == {_drv("made"): tuple(await _expected(tmp_path, "made", KEY))}
    assert await _sign(store_db) == {Verdict.ALREADY_SIGNED: 1}


async def test_only_the_operator_can_vouch_for_what_the_derivation_does_not_name(store_db: LocalStoreDB) -> None:
    """A signed output says nothing of who made it, so an entry can name any signed path of the store."""
    for name in ("proven", "floating", "misnamed", "swapped"):
        await _valid(store_db, name, KEY)
        await _entry(store_db, name)
    await _derivation(store_db, "proven")
    await _derivation(store_db, "misnamed", output="lib")
    await _derivation(store_db, "swapped", made="real")

    assert await _sign(store_db, unproven_after=None) == {Verdict.SIGNED: 1, Verdict.UNPROVEN: 3}
    assert {drv for drv, signed in (await _signatures(store_db)).items() if signed} == {_drv("proven")}
    assert await _sign(store_db) == {Verdict.SIGNED: 3, Verdict.ALREADY_SIGNED: 1}


async def test_the_operator_can_vouch_for_the_entries_after_one(store_db: LocalStoreDB) -> None:
    """A store that took entries from anybody until some day: only those recorded later are the operator's to vouch for."""
    for name in ("first", "second", "third"):
        await _valid(store_db, name, KEY)
        await _entry(store_db, name)
    rows = [entry.row for entry in await _Store(store_db).build_trace_after(0, 10, by_path=True)]
    assert await _sign(store_db, unproven_after=rows[1]) == {Verdict.SIGNED: 1, Verdict.UNPROVEN: 2}
    signed = [bool(entry.signatures) for entry in await _Store(store_db).build_trace_after(0, 10, by_path=True)]
    assert signed == [False, False, True]


async def test_what_the_store_did_not_sign_stays_unsigned(store_db: LocalStoreDB) -> None:
    await _valid(store_db, "alien")
    await _entry(store_db, "alien")
    await _valid(store_db, "borrowed", STRANGER)
    await _entry(store_db, "borrowed")
    await _valid(store_db, "content", ca="text:sha256:" + "0" * 52)
    await _entry(store_db, "content")
    await _entry(store_db, "deleted")
    await _valid(store_db, "unsized", KEY, size=0)
    await _entry(store_db, "unsized")
    await _valid(store_db, "extra", KEY)
    await _entry(store_db, "extra")

    counts = await _sign(store_db, unvouched={_path("extra")})

    assert counts == {Verdict.PATH_NOT_SIGNED: 4, Verdict.PATH_GONE: 1, Verdict.UNVOUCHED: 1}
    assert set((await _signatures(store_db)).values()) == {()}


async def test_a_malformed_signature_of_the_path_hides_no_good_one(store_db: LocalStoreDB) -> None:
    await _valid(store_db, "made", KEY)
    await store_db.nix.add_signatures(_path("made"), [Signature("store-1:AAAA"), Signature("other:AAAA")])
    await _entry(store_db, "made")

    assert await _sign(store_db) == {Verdict.SIGNED: 1}


async def test_an_entry_with_a_signature_that_nobody_can_read_stops_no_run(
    store_db: LocalStoreDB, tmp_path: Path
) -> None:
    await _valid(store_db, "made", KEY)
    await _entry(store_db, "made")
    codec = store_db.sql.codec
    await store_db.execute(
        store_db.sql.nix.update_build_trace_by_path, (codec.trace_signatures(["k:abc"]), _drv("made"), "out")
    )

    assert await _sign(store_db) == {Verdict.SIGNED: 1}
    assert await _signatures(store_db) == {_drv("made"): tuple(await _expected(tmp_path, "made", KEY))}


async def test_a_signature_over_another_entry_does_not_count(store_db: LocalStoreDB, tmp_path: Path) -> None:
    """The key's name is there, and the entry is not signed."""
    [other] = await _expected(tmp_path, "other", KEY)
    await _valid(store_db, "made", KEY)
    await _entry(store_db, "made", other)

    assert await _sign(store_db) == {Verdict.SIGNED: 1}
    [good] = await _expected(tmp_path, "made", KEY)
    assert set((await _signatures(store_db))[_drv("made")]) == {other, good}


async def test_a_new_key_signs_beside_the_old_one(store_db: LocalStoreDB, tmp_path: Path) -> None:
    both = await _expected(tmp_path, "made", KEY, SECOND)
    await _valid(store_db, "made", KEY)
    await _entry(store_db, "made", both[0])

    assert await _sign(store_db, KEY, SECOND) == {Verdict.SIGNED: 1}
    assert set((await _signatures(store_db))[_drv("made")]) == set(both)


async def test_a_dry_run_counts_and_writes_nothing(store_db: LocalStoreDB) -> None:
    await _valid(store_db, "made", KEY)
    await _entry(store_db, "made")

    assert await _sign(store_db, dry_run=True) == {Verdict.SIGNED: 1}
    assert await _signatures(store_db) == {_drv("made"): ()}


async def test_every_page_and_every_batch_is_signed(
    store_db: LocalStoreDB, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(trace_signing, "_PAGE", 3)
    monkeypatch.setattr(trace_signing, "_AT_ONCE", 2)
    names = [f"{letter}-made" for letter in "abcdfgh"]
    for name in names:
        await _valid(store_db, name, KEY)
        await _entry(store_db, name)

    assert await _sign(store_db) == {Verdict.SIGNED: 7}
    assert await _signatures(store_db) == {_drv(name): tuple(await _expected(tmp_path, name, KEY)) for name in names}


@dataclass
class _Busy(_Store):
    """A store in which another process changes two entries between the read and the write."""

    statements: Sequence[tuple[str, tuple[str, ...]]] = ()

    async def sign_build_trace(self, signed: Sequence[TraceEntry], *, by_path: bool) -> int:
        for statement, parameters in self.statements:
            await self.db.execute(statement, parameters)
        return await super().sign_build_trace(signed, by_path=by_path)


async def test_an_entry_that_changed_is_left_alone(store_db: LocalStoreDB) -> None:
    """A deleted one does not come back, and a signature of the old path does not go to the new one."""
    for name in ("moved", "gone", "kept"):
        await _valid(store_db, name, KEY)
        await _entry(store_db, name)
    mark = store_db.sql.nix.realisation_by_path.partition("drvPath = ")[2].partition(" ")[0]
    busy = _Busy(
        store_db,
        [
            (f"delete from BuildTraceV3 where drvPath = {mark}", (_drv("gone"),)),
            (f"update BuildTraceV3 set outputPath = {mark} where drvPath = {mark}", (_path("new"), _drv("moved"))),
        ],
    )

    counts = await _sign(store_db, store=busy)

    assert counts == {Verdict.SIGNED: 1, Verdict.CHANGED: 2}
    after = await _signatures(store_db)
    assert set(after) == {_drv("moved"), _drv("kept")}
    assert after[_drv("moved")] == ()
    assert after[_drv("kept")]


@contextlib.asynccontextmanager
async def _store_of_2_34(tmp_path: Path, *schemas: str) -> AsyncIterator[LocalStoreDB]:
    path = tmp_path / "db.sqlite"
    with closing(sqlite3.connect(path)) as conn, conn:
        for schema in (SCHEMA, *schemas):
            conn.executescript(schema)
    db = LocalStoreDB(db_path=path, store_path=None, read_only=False, drv_hash_interval=60.0)
    try:
        await db.backend.probe()
        db.schema = await db.backend.migrate()
        yield db
    finally:
        await db.close_db_pool()


async def test_the_table_of_nix_2_34_is_signed_in_its_shape(tmp_path: Path) -> None:
    async with _store_of_2_34(tmp_path, CA_SCHEMA_2_34) as db:
        await _valid(db, "made", KEY)
        await _entry(db, "made", by_path=False)

        # The table has the hash of the derivation, which proves nothing.
        assert await _sign(db, by_path=False, unproven_after=None) == {Verdict.UNPROVEN: 1}
        assert await _sign(db, by_path=False) == {Verdict.SIGNED: 1}
        expected = await _expected(tmp_path, "made", KEY, by_path=False)
        assert await _signatures(db, by_path=False) == {_drv("made", by_path=False): tuple(expected)}
        assert await _sign(db, by_path=False) == {Verdict.ALREADY_SIGNED: 1}


@pytest.mark.parametrize("by_path", [True, False])
async def test_a_store_with_no_build_trace_has_nothing_to_sign(tmp_path: Path, by_path: bool) -> None:
    async with _store_of_2_34(tmp_path) as db:
        assert await _sign(db, by_path=by_path) == {}


@dataclass
class _Proxy:
    """The part of a session that the handler reads."""

    request: bytes
    ctx: SimpleNamespace
    errors: list[str] = field(default_factory=list)

    @property
    def read_context(self) -> ReadContext:
        return ReadContext(reader=BytesReader(self.request), version=0x126)

    async def send_error(self, message: str) -> None:
        self.errors.append(message)


async def _handle(
    db: LocalStoreDB,
    key_file: Path | None,
    *,
    role: Role = Role.ADMIN,
    managed: bool = True,
    unproven_after: int | None = 0,
) -> tuple[_Proxy, object | None]:
    async def key_files() -> list[str]:
        return [] if key_file is None else [str(key_file)]

    store = SimpleNamespace(db=db, features={FEATURE_REALISATION_WITH_PATH})
    signer = Signer(
        cast("Any", store),
        key_files,
        sign_added_paths=False,
        unvouched=UnvouchedPaths(cast("Any", store)),
        build_trace=_Store(db),
    )
    writer = BytesWriter("test")
    await PynixdSignBuildTraceRequest(
        unproven=unproven_after is not None, unproven_after=unproven_after or 0
    ).to_writer(WriteContext(writer=writer, version=0x126))
    proxy = _Proxy(writer.get_bytes()[8:], SimpleNamespace(signer=signer if managed else None))
    answer = await PynixdSignBuildTraceHandler().handle(cast("Any", SimpleNamespace(proxy=proxy, role=role)))
    return proxy, answer


async def test_the_daemon_signs_with_its_own_keys_and_answers_the_counts(
    store_db: LocalStoreDB, tmp_path: Path
) -> None:
    file = tmp_path / "key"
    file.write_text(KEY.to_string())
    for name in ("made", "plugin"):
        await _valid(store_db, name, KEY)
        await _entry(store_db, name)
    await store_db.held_by.record(UNVOUCHED, [_path("plugin")], 1)

    proxy, careful = await _handle(store_db, file, unproven_after=None)
    assert proxy.errors == []
    assert careful == PynixdSignBuildTraceResponse(unproven=1, unvouched=1)
    _proxy, older = await _handle(store_db, file, unproven_after=1_000_000)
    assert older == careful

    _proxy, answer = await _handle(store_db, file)
    assert answer == PynixdSignBuildTraceResponse(signed=1, unvouched=1)


@pytest.mark.parametrize(
    ("given", "refusal"),
    [
        ({"role": Role.USER}, "administrative privileges"),
        ({"managed": False}, "does not manage this store"),
        ({}, "names no key"),
    ],
)
async def test_the_daemon_says_why_it_signs_nothing(tmp_path: Path, given: dict[str, Any], refusal: str) -> None:
    async with _store_of_2_34(tmp_path) as db:
        proxy, answer = await _handle(db, None, **given)

    assert answer is None
    [error] = proxy.errors
    assert refusal in error


async def test_a_key_that_cannot_be_read_is_an_error_and_not_an_empty_answer(tmp_path: Path) -> None:
    async with _store_of_2_34(tmp_path) as db:
        proxy, answer = await _handle(db, tmp_path / "absent")

    assert answer is None
    [error] = proxy.errors
    assert "secret-key-files" in error


async def _command(
    monkeypatch: pytest.MonkeyPatch, *argv: str, answer: PynixdSignBuildTraceResponse | None
) -> list[PynixdSignBuildTraceRequest]:
    """The command with the daemon faked out; *answer* ``None`` is a refusal. What it asked."""
    asked: list[PynixdSignBuildTraceRequest] = []

    async def call(
        request: PynixdSignBuildTraceRequest, *, raise_on_error: bool, sink: object
    ) -> PynixdSignBuildTraceResponse:
        del sink
        assert raise_on_error
        asked.append(request)
        if answer is None:
            raise BackendError("no key")
        return answer

    @contextlib.asynccontextmanager
    async def open_pynixd(*args: object) -> AsyncIterator[SimpleNamespace]:
        del args
        yield SimpleNamespace(call=call)

    monkeypatch.setattr(cli, "open_pynixd", open_pynixd)
    monkeypatch.setattr(cli, "load_settings", lambda: SimpleNamespace())
    monkeypatch.setattr(cli, "setup_logging", lambda settings: None)
    parser = argparse.ArgumentParser()
    cli.register(parser.add_subparsers())
    await cli._sign_build_trace_main(parser.parse_args(["sign-build-trace", *argv]))
    return asked


ANSWER = PynixdSignBuildTraceResponse(signed=2, already_signed=5, path_gone=7)


async def test_the_command_prints_each_count_that_is_not_zero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    [request] = await _command(monkeypatch, answer=ANSWER)

    assert (request.unproven, request.dry_run) == (False, False)
    assert [line.split(maxsplit=1) for line in capsys.readouterr().out.splitlines()] == [
        ["2", "signed"],
        ["5", "had the signature already"],
        ["7", "left: the store has no such output any more"],
    ]


async def test_a_dry_run_says_to_sign_also_when_there_is_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    [request] = await _command(monkeypatch, "--dry-run", "--unproven", answer=PynixdSignBuildTraceResponse())

    assert (request.unproven, request.unproven_after, request.dry_run) == (True, 0, True)
    assert capsys.readouterr().out.split(maxsplit=1) == ["0", "to sign\n"]


async def test_the_command_sends_the_id_that_the_operator_gives(monkeypatch: pytest.MonkeyPatch) -> None:
    [request] = await _command(monkeypatch, "--unproven-after", "36", answer=PynixdSignBuildTraceResponse())
    assert (request.unproven, request.unproven_after) == (True, 36)


@pytest.mark.parametrize("given", [["--unproven-after", "-1"], ["--unproven-after", "3", "--unproven"]])
async def test_the_command_refuses_an_id_that_says_nothing(monkeypatch: pytest.MonkeyPatch, given: list[str]) -> None:
    with pytest.raises(SystemExit):
        await _command(monkeypatch, *given, answer=PynixdSignBuildTraceResponse())


async def test_json_has_every_verdict(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    await _command(monkeypatch, "--json", answer=ANSWER)

    printed = json.loads(capsys.readouterr().out)
    assert printed == dict.fromkeys((verdict.value for verdict in Verdict), 0) | {
        "signed": 2,
        "already_signed": 5,
        "path_gone": 7,
    }


async def test_a_refusal_ends_the_command(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SystemExit, match="sign-build-trace: error: no key"):
        await _command(monkeypatch, answer=None)
