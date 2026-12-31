"""``developer.trace``: what pynixd decides, in its log."""

from __future__ import annotations

import inspect
import json
import logging
from typing import TYPE_CHECKING, Any

import pytest
import structlog
from pydantic import ValidationError

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd.build_queue import BuildQueue
from pynixd.cli.base import setup_logging
from pynixd.config import DeveloperSettings, PlacementTraceSettings, PynixdSettings
from pynixd.placement_trace import CandidateTrace, Outcome, PlacementDecision, PlacementTrace
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, StorePath
from pynixd.tracing import NO_TRACING, BuildTrace, Ending, Phase, Tracing
from pynixd.tracing_log import LoggedBuildTrace, LoggedTracing
from pynixd_store import developer
from pynixd_store.builder.disk_yield import LEAST, DiskYield, Give
from pynixd_store.developer import Moves, Subsystem
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, MutableMapping
    from pathlib import Path


@pytest.fixture(autouse=True)
def _off() -> Iterator[None]:
    yield
    developer.trace(())


@pytest.fixture
def lines() -> Iterator[list[MutableMapping[str, Any]]]:  # Any: structlog's event dictionary
    """The events that reach structlog."""
    with structlog.testing.capture_logs() as found:
        yield found


def _own_logging() -> None:
    setup_logging(PynixdSettings(log_level="WARNING"))


def _wrapper_filters() -> None:
    """As nixkube's central pod does."""
    structlog.configure(
        processors=[structlog.processors.JSONRenderer()],
        wrapper_class=structlog.make_filtering_bound_logger(logging.WARNING),
        logger_factory=structlog.PrintLoggerFactory(),
    )


@pytest.mark.parametrize("configure", [_own_logging, _wrapper_filters])
def test_a_traced_part_writes_below_the_log_level_and_no_other_does(
    configure: Callable[[], None], capsys: pytest.CaptureFixture[str]
) -> None:
    root = logging.getLogger()
    handlers, level, before = root.handlers[:], root.level, structlog.get_config()
    try:
        configure()
        developer.trace({Subsystem.YIELDING})
        developer.tell(Subsystem.YIELDING, "disk_limit", ios=20)
        developer.tell(Subsystem.BUILDS, "build_queued")
        structlog.get_logger("pynixd").info("not_a_trace")
        out = capsys.readouterr()
    finally:
        root.handlers[:], root.level = handlers, level
        structlog.configure(**before)
    [line] = [json.loads(line) for line in (out.out + out.err).splitlines()]
    assert (line["event"], line["trace"], line["ios"]) == ("disk_limit", "yielding", 20)


def test_the_setting_names_parts_or_all() -> None:
    assert DeveloperSettings().subsystems == frozenset()
    assert DeveloperSettings.model_validate({"trace": ["builds"]}).subsystems == {Subsystem.BUILDS}
    assert DeveloperSettings.model_validate({"trace": ["builds", "all"]}).subsystems == set(Subsystem)
    with pytest.raises(ValidationError):
        DeveloperSettings.model_validate({"trace": ["bulids"]})


def test_small_moves_of_a_limit_are_not_told() -> None:
    moves = Moves()
    assert [moves.due(limit) for limit in (4, 3.9, 2.1, 2, 2, 3.9, 4, 0)] == [
        True, False, False, True, False, False, True, True,
    ]  # fmt: skip
    assert moves.due(0.1)
    assert moves.due(0.1, always=True)


def test_a_cut_of_the_disk_limit_names_its_cause(tmp_path: Path, lines: list[MutableMapping[str, Any]]) -> None:
    disk = tmp_path / "sda"
    (disk / "holders").mkdir(parents=True)
    for number, name in enumerate(("sda", "store", "etcd")):
        device = tmp_path / name
        device.mkdir(exist_ok=True)
        (device / "dev").write_text(f"8:{number}\n")
        (device / "stat").write_text("0 0 0 0 0 0 0 0 0 0 0")
        if name != "sda":
            (device / "slaves").mkdir()
            (device / "slaves/sda").symlink_to(disk)
            (disk / "holders" / name).symlink_to(device)
    (tmp_path / "etcd/dm").mkdir()
    (tmp_path / "etcd/dm/name").write_text("vg0-etcd\n")
    builds = tmp_path / "builds"
    builds.mkdir()
    developer.trace({Subsystem.YIELDING})
    limit = DiskYield(builds, tmp_path / "store", Give(2))
    ios = 0
    for _ in range(40):
        ios += 1000
        (tmp_path / "store/stat").write_text(f"0 0 0 0 {ios} 0 {ios * 8} 0 0 0 0")
        (tmp_path / "etcd/stat").write_text(f"0 0 0 0 {ios} 0 {ios * 8} {ios * 6} 0 0 0")
        limit.step()
    assert limit.limit == LEAST
    first, *_, last = [line for line in lines if line["event"] == "disk_limit"]
    assert first["ios_before"] is None
    assert first["waited"] == {"vg0-etcd": {"ms": 6.0, "allowed_ms": 2}}
    assert last["ios"] == 20


async def test_a_builds_life_is_told_in_order(lines: list[MutableMapping[str, Any]]) -> None:
    developer.trace({Subsystem.BUILDS})
    queue = BuildQueue()
    queue.tracing = LoggedTracing(NO_TRACING)
    request = BuildDerivationRequest(
        drv_path=StorePath(path="/nix/store/00000000000000000000000000000001-a.drv"),
        derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh"),
        build_mode=BuildMode.NORMAL,
    )
    build_id, _ = await queue.enqueue(request)
    build = queue.by_id[build_id]
    local = FakeStore(LOCAL_STORE_ID)
    placer = fake_placer(queue, FixedRanking.of(local), Spawned(), local=local)
    full = {LOCAL_STORE_ID: 10**6}

    await placer.assign([build], full)
    await placer.assign([build], full)
    await placer.assign([build], {})
    with pytest.raises(OSError, match="lost"), build.trace.phase(Phase.BUILD):
        raise OSError("lost")
    build.trace.ended(Ending.FAILED, status=1, error="lost")

    assert [line["event"] for line in lines if line.get("trace") == "builds"] == [
        "build_queued",
        "build_waits",
        "build_assigned",
        "build_phase_started",
        "build_phase_ended",
        "build_ended",
    ]


@pytest.mark.parametrize(("logged", "base"), [(LoggedBuildTrace, BuildTrace), (LoggedTracing, Tracing)])
def test_the_log_hands_everything_on(logged: type, base: type) -> None:
    """A method of the base records nothing: one that the logged class leaves out never reaches the spans."""
    methods = {name for name, value in vars(base).items() if inspect.isfunction(value) and not name.startswith("_")}
    assert methods
    assert methods - vars(logged).keys() == set()


def test_a_placement_is_told_without_a_database(lines: list[MutableMapping[str, Any]]) -> None:
    trace = PlacementTrace(None, PlacementTraceSettings())
    decision = PlacementDecision(
        pass_id=1, build_id="b", attempt=0, drv_path="/nix/store/x.drv", name="x", system="s", shape="x",
        queued_ms=5, expected_build_ms=None, outcome=Outcome.WAITING, reason="no_store",
        candidates=[CandidateTrace(store_id="s1", reason="unhealthy")],
    )  # fmt: skip
    assert not trace.enabled
    trace.record(decision)
    assert lines == []
    developer.trace({Subsystem.SCHEDULING})
    assert trace.enabled
    trace.record(decision)
    [line] = lines
    assert (line["outcome"], line["reason"]) == ("waiting", "no_store")
    assert line["stores"] == [{"store": "s1", "rank": None, "score": None, "roomy": None, "reason": "unhealthy"}]
