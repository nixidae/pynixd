"""nixidae/nixidae#2147: the builder times each step of output handling, and the controller puts it on the trace.

A Domicile pin bump spent 400 s between the builder's end and the build's answer, and no log line or span said
where.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from nix_daemon_protocol.build_resources import OutputTimes
from nix_daemon_protocol.derivation_output import DerivationOutput
from pynixd.execution import output_time_attributes
from pynixd_store.builder import outputs
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    import pytest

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
