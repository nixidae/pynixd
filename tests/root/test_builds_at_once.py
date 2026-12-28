"""Builds that run at once and share the machine's uids leave each other alone.

A node of a cluster has a builder that takes several builds at once, and a second program that builds beside it. Both
take ids from one pool, ``/nix/var/nix/userpool2`` (``pynixd_store/builder/users.py``). A Nix daemon kills by uid, so
one uid in two builds ends one of them. Here the builds succeed, fail or lose their client at random moments, and each other
build has to end as its script says. A case has a pool of its own: with the machine's, the other workers' builds take
the low slots, and the two programs of a case seldom meet on one.
"""

from __future__ import annotations

import os
import random
import time
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Final

import anyio
import pytest

from pynixd_store.builder import users as build_users
from tests._conftest.helpers import rmtree_robust
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.root._own import GROUP, IDS_PER_BUILD, ROOT, START_ID

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from pynixd.config import LocalSocketStoreSpec

HERE = ROOT / "builds-at-once"
AT_ONCE: Final = 4
SLOTS: Final = 16
SECONDS: Final = float(os.environ.get("PYNIXD_BUILDS_AT_ONCE_SECONDS", "20"))
LONGEST: Final = SECONDS + 40
"""A busy machine runs few builds in :data:`SECONDS`: then a case goes on until it has seen enough."""
SEED: Final = int(os.environ.get("PYNIXD_BUILDS_AT_ONCE_SEED", "2387"))

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="build users need root")


class End(StrEnum):
    succeeds = "succeeds"
    fails = "fails"
    loses_its_client = "loses its client"


class Beside(StrEnum):
    """The program that builds beside pynixd, and where its uids come from."""

    pynixd_same_pool = "pynixd, same pool"
    nix_same_pool = "nix-daemon, same pool"
    nix_group = "nix-daemon, build-users-group"
    pynixd_other_pool = "pynixd, other pool"
    """The same ids from a pool of its own."""
    nix_other_pool = "nix-daemon, other pool"
    """The daemon ends pynixd's builds then, and pynixd cannot prevent it. The daemon's builds live."""


OTHER_POOL: Final = (Beside.pynixd_other_pool, Beside.nix_other_pool)


@dataclass(frozen=True)
class Ran:
    """A build whose script ran to its end, in seconds since the boot."""

    uid: str
    start: float
    end: float

    def beside(self, other: Ran) -> bool:
        return self.start < other.end and other.start < self.end


@dataclass
class Seen:
    count: dict[End, int] = field(default_factory=lambda: dict.fromkeys(End, 0))
    wrong: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class Together:
    """What the builds of the two programs shared."""

    pairs: int
    """Two builds, one of each program, that ran at the same time."""
    one_uid: int
    """Of these, the ones with one uid."""
    in_turn: int
    """The uids that both programs used."""

    @classmethod
    def read(cls, shared: Path) -> Together:
        ran: dict[bool, list[Ran]] = {True: [], False: []}
        for path in shared.glob("ran-*"):
            if len(words := path.read_text().split()) != 3:
                continue  # stopped between the shell's open and its write
            uid, start, end = words
            ran[path.name.startswith("ran-node")].append(Ran(uid, float(start), float(end)))
        pairs = [(ours, theirs) for ours in ran[True] for theirs in ran[False] if ours.beside(theirs)]
        return cls(
            pairs=len(pairs),
            one_uid=sum(ours.uid == theirs.uid for ours, theirs in pairs),
            in_turn=len({r.uid for r in ran[True]} & {r.uid for r in ran[False]}),
        )


def _drv(name: str, seconds: int, code: int, *, leftover: bool) -> str:
    """A builder that waits, writes its uid and its times, and ends with *code*. The sandbox's shell has no ``sleep``,
    and its ``read -t`` refuses a fraction: the builder would go on at once."""
    lines = [
        "read inside outside count < /proc/self/uid_map",
        "read start idle < /proc/uptime",
        "( read -t 30 x <> /shared/pipe ) &" if leftover else "",
        f"read -t {seconds} x <> /shared/pipe",
        "read end idle < /proc/uptime",
        f"echo $outside $start $end > /shared/ran-{name}",
        f"exit {code}" if code else "echo done > $out",
    ]
    return (
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f"args = [ (builtins.toFile \"{name}.sh\" ''\n{chr(10).join(lines)}\n'') ]; }}"
    )


async def _build_while(
    going_on: Callable[[], bool], url: str, shared: Path, who: str, rng: random.Random, seen: Seen
) -> None:
    number = 0
    while going_on():
        number += 1
        name = f"{who}-{number}"
        end = rng.choices(list(End), weights=[4, 2, 2])[0]
        code = 7 if end is End.fails else 0
        expr = _drv(name, rng.choice((0, 1, 1, 2)), code, leftover=rng.random() < 0.3)
        rc, err = None, ""
        with anyio.move_on_after(rng.uniform(0.2, 1.5) if end is End.loses_its_client else 60):
            rc, _out, err, _both = await run_subproc(
                [
                    *(NIX_BIN, "build", "--store", url, "--impure", "--no-link"),
                    *("--option", "extra-sandbox-paths", f"/shared={shared}", "--expr", expr),
                ],
                verbose=False,
                expected_retcode=None,
            )
        seen.count[end] += 1
        good = {
            End.succeeds: rc == 0,
            End.fails: rc not in (None, 0) and "exit code 7" in err,
            End.loses_its_client: rc in (None, 0),
        }[end]
        if not good:
            seen.wrong.append(f"{name} ({end}): exit {rc}: {err[-600:]}")


@pytest.mark.parametrize("beside", list(Beside), ids=[beside.name for beside in Beside])
async def test_each_build_ends_as_its_script_says(
    tmp_path: Path,
    beside: Beside,
    monkeypatch: pytest.MonkeyPatch,
    record_property: Callable[[str, object], None],
) -> None:
    rmtree_robust(HERE)
    shared = HERE / "shared"
    shared.mkdir(parents=True)
    shared.chmod(0o777)
    os.mkfifo(shared / "pipe")
    (shared / "pipe").chmod(0o666)
    state = HERE / "state"

    def pool_dir(store_state: Path, _relocated: object, *, auto: bool = False) -> Path:
        return (store_state if beside in OTHER_POOL else state) / ("userpool2" if auto else "userpool")

    monkeypatch.setattr(build_users, "pool_dir", pool_dir)

    def spec(name: str, *, group: bool = False) -> LocalSocketStoreSpec:
        config = for_test_store(substituters=(), experimental_features=("auto-allocate-uids",))
        config.max_jobs = AT_ONCE
        if group:
            config.build_users_group = GROUP
        else:
            config.auto_allocate_uids = True
            config.start_id = START_ID
            config.id_count = SLOTS * IDS_PER_BUILD
        return make_test_spec(
            store_id="local",
            store_path=HERE / name,
            no_probe=True,
            nix_config=config,
            extra_env={"NIX_STATE_DIR": str(state)},
        )

    other_side = Side.pynixd if beside in (Beside.pynixd_same_pool, Beside.pynixd_other_pool) else Side.daemon
    sockets = {name: tmp_path / f"{name}.sock" for name in ("node", "other")}
    builder, other = Seen(), Seen()

    def shows(together: Together) -> bool:
        # With `build-users-group` the two take other uids, and with a pool of its own a uid shows nothing.
        turn = beside in OTHER_POOL or beside is Beside.nix_group or together.in_turn > 0
        return together.pairs > 0 and turn and all(builder.count[end] for end in End)

    async with (
        serve(Side.pynixd, spec("node"), sockets["node"]),
        serve(other_side, spec("other", group=beside is Beside.nix_group), sockets["other"]),
        anyio.create_task_group() as tg,
    ):
        begin = time.monotonic()

        def going_on() -> bool:
            past = time.monotonic() - begin
            return past < SECONDS or (past < LONGEST and not shows(Together.read(shared)))

        urls = {name: f"unix://{socket}?root={HERE / name}" for name, socket in sockets.items()}
        for lane in range(AT_ONCE):
            rng = random.Random(f"{SEED} {beside} {lane}")
            tg.start_soon(_build_while, going_on, urls["node"], shared, f"node{lane}", rng, builder)
        rng = random.Random(f"{SEED} {beside} other")
        tg.start_soon(_build_while, going_on, urls["other"], shared, "other", rng, other)
    together = Together.read(shared)
    said = (
        f"{beside}: builder {builder.count}, beside {other.count}, {together.pairs} pairs at the same time, "
        f"{together.one_uid} of them with one uid, {together.in_turn} uids used by both"
    )
    record_property("builds", said)
    wrong = other.wrong if beside is Beside.nix_other_pool else builder.wrong + other.wrong
    assert not wrong, f"{len(wrong)} wrong ends; {said}: " + "\n".join(wrong[:5])
    assert shows(together), f"too little ran at the same time, so this shows nothing: {said}"
    if beside not in OTHER_POOL:
        assert not together.one_uid, said
