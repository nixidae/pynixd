"""A Python file of the setting ``plugins`` runs in pynixd's process, so nobody else may be able to change it."""

from __future__ import annotations

import os
from pathlib import Path

import pytest
import structlog

from pynixd import trusted_file
from pynixd.plugins import import_plugin
from pynixd.trusted_file import Owners

OWNERS = Owners(frozenset({os.getuid()}), Path("/nix/store"))
FILTER = "from __future__ import annotations\nSEEN = __name__\ndef filter(logger, level, event):\n    return event\n"


@pytest.fixture
def root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(trusted_file, "_ROOT", tmp_path)
    tmp_path.chmod(0o755)
    (tmp_path / "filter.py").write_text(FILTER)
    (tmp_path / "filter.py").chmod(0o644)
    return tmp_path


def test_a_safe_file_runs_and_leaves_nothing_beside_it(root: Path) -> None:
    module = import_plugin(Path("/filter.py"), OWNERS)
    assert module is not None
    assert (module.SEEN, module.filter(None, "info", {"event": "x"})) == ("pynixd_plugin", {"event": "x"})
    assert [each.name for each in root.iterdir()] == ["filter.py"]


def test_a_file_that_others_can_write_does_not_run(root: Path) -> None:
    (root / "filter.py").write_text("raise SystemExit('it ran')")
    (root / "filter.py").chmod(0o666)
    with structlog.testing.capture_logs() as logs:
        assert import_plugin(Path("/filter.py"), OWNERS) is None
    [event] = logs
    assert event["event"] == "plugin_refused"
    assert "everybody can write '/filter.py'" in event["reason"]


@pytest.mark.parametrize("text", ["def", "raise RuntimeError('no')", None])
def test_a_broken_or_missing_file_is_left_out(root: Path, text: str | None) -> None:
    if text is None:
        (root / "filter.py").unlink()
    else:
        (root / "filter.py").write_text(text)
    with structlog.testing.capture_logs() as logs:
        assert import_plugin(Path("/filter.py"), OWNERS) is None
    assert [event["event"] for event in logs] == ["plugin_import_failed"]
