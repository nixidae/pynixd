"""The names and the lifetime of published installers: nixidae/nixidae#2347.

`ci/publish_installers.py` is a script outside any package, so it loads by path. `gh` is a fake here: what
GitHub does with an upload is not checked.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).parent.parent.parent / "ci" / "publish_installers.py"
_spec = importlib.util.spec_from_file_location("publish_installers", _SCRIPT)
if _spec is None or _spec.loader is None:
    raise RuntimeError("cannot load publish_installers.py")
publish = importlib.util.module_from_spec(_spec)
# `dataclass` reads the class's module from `sys.modules`.
sys.modules[_spec.name] = publish
_spec.loader.exec_module(publish)

NOW = datetime(2026, 12, 28, tzinfo=UTC)
A, B, C = "a" * 32, "b" * 32, "c" * 32


def _name(digest: str, system: str = "x86_64-linux") -> str:
    return f"pynixd-{digest}-{system}.tar.zst"


def _asset(name: str, days: int, *, complete: bool = True) -> object:
    return publish.Asset(name, NOW - timedelta(days=days), complete)


def test_a_name_has_the_hash_of_the_store_path() -> None:
    out = f"/nix/store/{A}-pynixd-tarball-pynixd-0.1.0-aarch64-darwin"
    assert publish.named("pynixd-aarch64-darwin.tar.xz", out) == f"pynixd-{A}-aarch64-darwin.tar.xz"


@pytest.mark.parametrize("out", ["", "/tmp/x", f"/nix/store/{A[:31]}-short"])
def test_a_name_needs_a_store_path(out: str) -> None:
    with pytest.raises(ValueError, match="not a store path"):
        publish.named("pynixd-x86_64-linux.tar.zst", out)


def test_old_installers_expire_and_young_ones_stay() -> None:
    assets = [_asset(_name(A), 91), _asset(_name(B), 89), _asset(_name(C), 1)]
    assert publish.expired(assets, set(), NOW) == [_name(A)]


def test_the_newest_of_each_system_stays_whatever_its_age() -> None:
    arm = _name(C, "aarch64-linux")
    assets = [_asset(_name(A), 300), _asset(_name(B), 200), _asset(arm, 400)]
    assert publish.expired(assets, set(), NOW) == [_name(A)]


def test_an_upload_that_did_not_end_is_not_the_newest() -> None:
    assets = [_asset(_name(A), 300), _asset(_name(B), 200, complete=False)]
    assert publish.expired(assets, set(), NOW) == [_name(B)]


def test_an_installer_of_this_run_stays_whatever_its_age() -> None:
    assets = [_asset(_name(A), 300), _asset(_name(B), 1)]
    assert publish.expired(assets, {_name(A)}, NOW) == []


def test_a_file_with_another_name_is_not_deleted() -> None:
    assets = [_asset("pynixd-x86_64-linux.tar.zst", 300), _asset(_name(A), 300), _asset(_name(B), 1)]
    assert publish.expired(assets, {_name(A)}, NOW) == []


def test_a_run_uploads_what_is_missing_and_leaves_the_rest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for system, digest in (("x86_64-linux", A), ("aarch64-linux", B)):
        (tmp_path / f"pynixd-{system}.tar.zst").write_text(system)
        (tmp_path / f"out-path-{system}").write_text(f"/nix/store/{digest}-pynixd-tarball\n")
    calls: list[tuple[str, ...]] = []

    def gh(*args: str) -> str:
        if args[1] == "view":
            created = datetime.now(UTC).isoformat()
            return json.dumps({"assets": [{"name": _name(A), "createdAt": created, "state": "uploaded"}]})
        calls.append(args)
        return ""

    monkeypatch.setattr(publish, "_gh", gh)
    monkeypatch.setattr(sys, "argv", ["publish_installers.py", "tag", str(tmp_path)])
    publish.main()

    uploaded = tmp_path / _name(B, "aarch64-linux")
    assert calls == [("release", "upload", "tag", str(uploaded), "--clobber")]
    assert uploaded.read_text() == "aarch64-linux"
