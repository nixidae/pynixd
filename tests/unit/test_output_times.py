"""nixidae/nixidae#2147: the builder times each step of output handling, and the controller puts it on the trace.

A Domicile pin bump spent 400 s between the builder's end and the build's answer, and no log line or span said
where.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

import pytest

from nix_daemon_protocol.build_resources import BuildResources, OutputTimes, StepUsage
from nix_daemon_protocol.constants import (
    FEATURE_PYNIXD_BUILD_RESOURCES,
    FEATURE_PYNIXD_HASH_BACKEND,
    FEATURE_PYNIXD_OUTPUT_CPU,
    FEATURE_PYNIXD_OUTPUT_TIMES,
    PYNIXD_FEATURES,
)
from nix_daemon_protocol.context import ReadContext, WriteContext
from nix_daemon_protocol.derivation_output import DerivationOutput
from pynixd import wire
from pynixd.execution import output_time_attributes
from pynixd_store import native
from pynixd_store.builder import outputs
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

OUT = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-x"
STEP = 0.05


def _slow[T](call: Callable[..., T]) -> Callable[..., T]:
    def slow(*args: Any, **kwargs: Any) -> T:
        time.sleep(STEP)
        return call(*args, **kwargs)

    return slow


def test_collect_outputs_times_each_step(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    out = tmp_path / OUT.lstrip("/")
    out.mkdir(parents=True)
    (out / "file").write_text("text\n")
    (tmp_path / "real").mkdir()
    for name in ("canonicalise", "scan_for_references", "_nar_hash"):
        monkeypatch.setattr(outputs, name, _slow(getattr(outputs, name)))
    collected = outputs.collect_outputs(
        StorePath("/nix/store/0123456789abcdfghijklmnpqrsvwxyz-x.drv"),
        {"out": DerivationOutput(path=OUT)},
        scratch={"out": StorePath(OUT)},
        known={"out": StorePath(OUT)},
        drv_name="x",
        chroot_root=tmp_path,
        real_store_dir=tmp_path / "real",
        store_dir="/nix/store",
        input_paths=set(),
        valid=set(),
        discard=set(),
    )
    times = collected.times
    least = int(STEP * 1000)
    assert times.canonicalise_ms >= least
    assert times.refscan_ms >= least
    assert times.nar_hash_ms >= least


def test_the_controller_names_each_step_on_the_attempt() -> None:
    attributes = output_time_attributes(OutputTimes(refscan_ms=52_400, optimise_ms=75_300))
    assert attributes["pynixd.outputs.refscan_ms"] == 52_400
    assert attributes["pynixd.outputs.optimise_ms"] == 75_300
    assert attributes["pynixd.outputs.place_ms"] == 0


def test_a_builder_that_sent_no_times_adds_nothing() -> None:
    """An older builder, a Nix one, or a build that failed before its outputs: zeros, which are not a measurement."""
    assert output_time_attributes(OutputTimes()) == {}


async def _write(resources: BuildResources, features: frozenset[str]) -> bytes:
    writer = wire.BytesWriter("test")
    await resources.to_writer(WriteContext(writer=writer, version=0, features=features))
    return writer.get_bytes()


@pytest.mark.anyio
async def test_the_times_travel_only_to_a_peer_that_names_their_feature() -> None:
    """A controller without :data:`FEATURE_PYNIXD_OUTPUT_TIMES` still reads the rest of the record, OOM kills too."""
    times = OutputTimes(refscan_ms=52_400, total_ms=611_000)
    both = frozenset({FEATURE_PYNIXD_BUILD_RESOURCES, FEATURE_PYNIXD_OUTPUT_TIMES})
    raw = await _write(BuildResources(measured=1, oom_kills=1, output_times=times), both)
    read = await BuildResources.from_reader(ReadContext(reader=wire.BytesReader(raw), version=0, features=both))
    assert read.output_times == times
    assert read.oom_kills == 1
    older = frozenset({FEATURE_PYNIXD_BUILD_RESOURCES})
    assert await _write(BuildResources(measured=1, oom_kills=1, output_times=times), older) == await _write(
        BuildResources(measured=1, oom_kills=1), older
    )


@pytest.mark.anyio
async def test_the_hash_backend_travels_only_to_a_peer_that_names_its_feature() -> None:
    """nixidae/nixidae#2153: the trace says whether auto-optimise-store hashed in ``pynixd_native`` or in Python."""
    times = OutputTimes(optimise_ms=2_100, optimise_backend="native")
    every = frozenset({FEATURE_PYNIXD_BUILD_RESOURCES, FEATURE_PYNIXD_OUTPUT_TIMES, FEATURE_PYNIXD_HASH_BACKEND})
    raw = await _write(BuildResources(measured=1, output_times=times), every)
    read = await BuildResources.from_reader(ReadContext(reader=wire.BytesReader(raw), version=0, features=every))
    assert read.output_times == times
    older = frozenset({FEATURE_PYNIXD_BUILD_RESOURCES, FEATURE_PYNIXD_OUTPUT_TIMES})
    assert await _write(BuildResources(measured=1, output_times=times), older) == await _write(
        BuildResources(measured=1, output_times=OutputTimes(optimise_ms=2_100)), older
    )


def test_the_hash_backend_is_a_span_attribute() -> None:
    attributes = output_time_attributes(OutputTimes(optimise_ms=2_100, optimise_backend="native"))
    assert attributes["pynixd.outputs.optimise_backend"] == "native"
    assert attributes["pynixd.outputs.optimise_ms"] == 2_100


def _busy[T](call: Callable[..., T]) -> Callable[..., T]:
    def busy(*args: Any, **kwargs: Any) -> T:
        until = time.process_time() + STEP
        while time.process_time() < until:
            pass
        return call(*args, **kwargs)

    return busy


def test_collect_outputs_measures_the_cpu_of_each_step(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """nixidae/nixidae#2186: CPU time beside wall time says whether a slow step computes, or waits."""
    out = tmp_path / OUT.lstrip("/")
    out.mkdir(parents=True)
    (out / "file").write_text("text\n")
    (tmp_path / "real").mkdir()
    for name in ("canonicalise", "scan_for_references", "_nar_hash"):
        monkeypatch.setattr(outputs, name, _busy(getattr(outputs, name)))
    collected = outputs.collect_outputs(
        StorePath("/nix/store/0123456789abcdfghijklmnpqrsvwxyz-x.drv"),
        {"out": DerivationOutput(path=OUT)},
        scratch={"out": StorePath(OUT)},
        known={"out": StorePath(OUT)},
        drv_name="x",
        chroot_root=tmp_path,
        real_store_dir=tmp_path / "real",
        store_dir="/nix/store",
        input_paths=set(),
        valid=set(),
        discard=set(),
    )
    times = collected.times
    least = int(STEP * 1000) // 2
    for usage in (times.canonicalise_cpu, times.refscan_cpu, times.nar_hash_cpu):
        assert usage.user_ms + usage.system_ms >= least
    assert times.threads == native.threads()


@pytest.mark.anyio
async def test_the_cpu_travels_only_to_a_peer_that_names_its_feature() -> None:
    times = OutputTimes(
        refscan_ms=68_800,
        threads=32,
        optimise_walk_ms=90_000,
        refscan_cpu=StepUsage(user_ms=1_200, system_ms=300, read_blocks=40),
    )
    every = frozenset(PYNIXD_FEATURES)
    raw = await _write(BuildResources(measured=1, output_times=times), every)
    read = await BuildResources.from_reader(ReadContext(reader=wire.BytesReader(raw), version=0, features=every))
    assert read.output_times == times
    older = every - {FEATURE_PYNIXD_OUTPUT_CPU}
    assert await _write(BuildResources(measured=1, output_times=times), older) == await _write(
        BuildResources(measured=1, output_times=OutputTimes(refscan_ms=68_800)), older
    )


def test_each_cpu_counter_is_a_span_attribute() -> None:
    attributes = output_time_attributes(
        OutputTimes(refscan_ms=68_800, threads=32, refscan_cpu=StepUsage(user_ms=1_200, system_ms=300))
    )
    assert attributes["pynixd.outputs.refscan_cpu.user_ms"] == 1_200
    assert attributes["pynixd.outputs.refscan_cpu.system_ms"] == 300
    assert attributes["pynixd.outputs.threads"] == 32
