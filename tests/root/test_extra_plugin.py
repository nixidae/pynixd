"""The directories of an ``extra`` plugin, on real mounts and for a build user (``docs/design/build-terms.md``)."""

from __future__ import annotations

import contextlib
import os
import subprocess
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from pynixd.config import ExtraPluginSpec
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.serde import BuildResultStatus
from pynixd.store.probe import probe_request
from pynixd.terms import Terms
from tests._conftest.client_options import set_options
from tests._conftest.constants import _NO_PROBE_FEATURE_MATRIX
from tests._conftest.helpers import rmtree_robust
from tests._conftest.invariants import Invariant
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import make_test_spec
from tests.functional._delta import client
from tests.root._own import IDS_PER_BUILD, RANGE_START_ID, ROOT

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

    from pynixd.serde import BuildResult
    from pynixd.store import ExternalUnixStore

HERE = ROOT / "extra-plugin"
RANGES: dict[str, Any] = {
    "no_probe": True,
    "feature_matrix": {
        system: {*features, "uid-range", "extra-shared"} for system, features in _NO_PROBE_FEATURE_MATRIX.items()
    },
}
CLONES = HERE / "store/nix/var/nix/plugins/extra/.mounts"
AT = "/build/shared"

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="root makes the mounts")


@pytest.fixture
def source() -> Iterator[Path]:
    """A directory of root with two files, and a file system below it that everybody can write."""
    rmtree_robust(HERE)
    source = HERE / "source"
    (source / "below").mkdir(parents=True)
    (source / "file").write_text("from the host\n")
    (source / "secret").write_text("for root alone\n")
    (source / "secret").chmod(0o600)
    subprocess.run(["mount", "-t", "tmpfs", "-o", "mode=0777", "none", str(source / "below")], check=True)
    source.chmod(0o755)
    yield source
    assert (source / "below").is_mount(), "the clone took the mount of the host with it"
    subprocess.run(["umount", str(source / "below")], check=True)


@contextlib.asynccontextmanager
async def _peer(tmp_path: Path, *paths: dict[str, Any], **settings: Any) -> AsyncIterator[ExternalUnixStore]:
    if any(path.get("write") for path in paths):
        (HERE / "source").chmod(0o700)
    extra = ExtraPluginSpec.model_validate({"kind": "extra", "name": "shared", "paths": list(paths)})
    spec = make_test_spec(store_path=HERE / "store", derivation_plugins=[extra], **settings)
    async with (
        serve(Side.pynixd, spec, tmp_path / "pynixd.sock"),
        client(tmp_path / "pynixd.sock", HERE / "store") as peer,
    ):
        yield peer


async def _build(peer: ExternalUnixStore, name: str, script: str, *, features: str = "") -> tuple[BuildResult, str]:
    """With *features* the derivation asks for the plugin itself, and else a rule gives it."""
    asked = probe_request(name, os.uname().machine + "-linux", features, ["-c", script])
    if not features:
        asked = BuildWithTermsRequest(
            drv_path=asked.drv_path,
            derivation=asked.derivation,
            build_mode=asked.build_mode,
            terms=Terms(plugins=("extra-shared",)).to_text(),
        )
    async with peer.build_conn() as conn:
        answer = await conn.call(asked, keep_logs=True, options=set_options(max_build_jobs=2))
    return answer.result, " ".join(str(message) for message in answer.logs.messages)


def _clones() -> list[Path]:
    return list(CLONES.iterdir()) if CLONES.exists() else []


READS = f"""
read line < {AT}/file; echo "read: $line"
(echo x > {AT}/file) 2>/dev/null && echo "wrote file"
(echo x > {AT}/below/new) 2>/dev/null && echo "wrote below"
(read line < {AT}/secret) 2>/dev/null && echo "read secret"
while read id parent dev root at options rest; do
  case $at in {AT}*) echo "mount: $at $options" ;; esac
done < /proc/self/mountinfo
echo done > $out
"""


async def test_a_directory_is_read_only_with_all_that_is_mounted_below(tmp_path: Path, source: Path) -> None:
    async with _peer(tmp_path, {"source": str(source), "target": AT}) as peer:
        result, said = await _build(peer, "reads", READS)
    assert result.status == BuildResultStatus.BUILT, result.error_msg
    assert "read: from the host" in said
    assert "wrote" not in said
    assert "read secret" not in said, "the owners stay as they are"
    for at in (AT, f"{AT}/below"):
        assert f"mount: {at} ro,nosuid,nodev" in said
    assert _clones() == []


async def test_a_build_user_writes_as_the_owner_and_the_next_one_too(tmp_path: Path, source: Path) -> None:
    """Two builds at the same time have two users. Each changes a file of root, and the one that the other build made."""
    script = f"""
        echo ME >> {AT}/file && echo ME > {AT}/ME || exit 1
        while [ ! -e {AT}/OTHER ]; do read -t 0.1 x < /dev/zero || :; done
        echo ME >> {AT}/OTHER && echo done > $out"""
    results: list[BuildResult] = []

    async def build(peer: ExternalUnixStore, me: str, other: str) -> None:
        result, _ = await _build(peer, me, script.replace("ME", me).replace("OTHER", other))
        results.append(result)

    async with (
        _peer(tmp_path, {"source": str(source), "target": AT, "write": True}) as peer,
        anyio.create_task_group() as builds,
    ):
        builds.start_soon(build, peer, "one", "two")
        builds.start_soon(build, peer, "two", "one")
    assert [result.status for result in results] == [BuildResultStatus.BUILT] * 2, [r.error_msg for r in results]
    assert sorted((source / "file").read_text().split("\n")) == ["", "from the host", "one", "two"]
    for made in ("one", "two"):
        stat = (source / made).stat()
        assert (stat.st_uid, stat.st_gid) == (0, 0)
    assert _clones() == []


async def test_what_is_missing_is_made_only_to_write(tmp_path: Path, source: Path) -> None:
    missing = {"source": str(source / "new/deep"), "target": AT}
    async with _peer(tmp_path, {"source": str(source), "target": "/first"}, missing) as peer:
        result, _ = await _build(peer, "missing", "echo done > $out")
        assert result.status == BuildResultStatus.PERMANENT_FAILURE, "no other machine has it either"
        assert f"'{source}/new/deep' is missing" in str(result.error_msg)
        assert _clones() == [], "the clone of the first path"
    async with _peer(tmp_path, missing | {"write": True}) as peer:
        result, _ = await _build(peer, "made", f"echo x > {AT}/x && echo done > $out")
        assert result.status == BuildResultStatus.BUILT, result.error_msg
    assert (source / "new/deep/x").read_text() == "x\n"


async def test_a_build_with_many_ids_has_root_s_files_and_those_of_nobody_else(tmp_path: Path, source: Path) -> None:
    """Root of the sandbox may do anything to a file whose owner has an id there."""
    (source / "theirs").write_text("of a user\n")
    (source / "theirs").chmod(0o600)
    os.chown(source / "theirs", 1000, 1000)
    config = for_test_store(substituters=(), experimental_features=("auto-allocate-uids", "cgroups"))
    config.auto_allocate_uids, config.start_id, config.id_count = True, RANGE_START_ID, IDS_PER_BUILD
    config.system_features = ["uid-range"]
    script = f"""
        read n n count < /proc/self/uid_map; echo "ids: $count"
        echo mine >> {AT}/secret || exit 1
        (read line < {AT}/theirs) 2>/dev/null && echo "read theirs"
        echo done > $out"""
    path = {"source": str(source), "target": AT, "write": True}
    async with _peer(tmp_path, path, nix_config=config, **RANGES) as peer:
        result, said = await _build(peer, "range", script, features="uid-range extra-shared")
    assert result.status == BuildResultStatus.BUILT, result.error_msg
    assert f"ids: {IDS_PER_BUILD}" in said, "the control"
    assert "read theirs" not in said
    assert (source / "secret").read_text() == "for root alone\nmine\n"


async def test_the_clone_that_a_killed_pynixd_left_goes_away(tmp_path: Path, source: Path) -> None:
    dead = subprocess.Popen(["true"])
    dead.wait()
    left, beside = CLONES / f"{dead.pid}-x.drv-0", CLONES / f"{os.getppid()}-x.drv-0"
    for clone in (left, beside):
        clone.mkdir(parents=True)
        subprocess.run(["mount", "--bind", str(source), str(clone)], check=True)
    async with _peer(tmp_path, {"source": str(source), "target": AT}) as peer:
        result, _ = await _build(peer, "sweeps", "echo done > $out")
    assert result.status == BuildResultStatus.BUILT, result.error_msg
    assert _clones() == [beside], "another pynixd runs beside this one"
    subprocess.run(["umount", str(beside)], check=True)


async def test_a_directory_that_others_can_replace_is_refused(tmp_path: Path, source: Path) -> None:
    (source / "open/in").mkdir(parents=True)
    (source / "open").chmod(0o777)
    async with _peer(tmp_path, {"source": str(source / "open/in"), "target": AT}) as peer:
        result, _ = await _build(peer, "open", "echo done > $out")
    assert result.status == BuildResultStatus.PERMANENT_FAILURE
    assert f"everybody can write '{source}/open'" in str(result.error_msg)


@pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason="the client leaves while its build runs")
async def test_the_clone_goes_with_a_build_that_fails_or_is_cancelled(tmp_path: Path, source: Path) -> None:
    async with _peer(tmp_path, {"source": str(source), "target": AT, "write": True}) as peer:
        result, _ = await _build(peer, "fails", "exit 1")
        assert result.status == BuildResultStatus.PERMANENT_FAILURE
        assert _clones() == []
        async with anyio.create_task_group() as builds:
            builds.start_soon(_build, peer, "waits", f"echo x > {AT}/runs && while :; do :; done")
            with anyio.fail_after(60):
                while not (source / "runs").exists():  # the build is another process, with no event here
                    await anyio.sleep(0.05)
            assert len(_clones()) == 1, "the control"
            builds.cancel_scope.cancel()
    # The server ended with the peer, and so did the build.
    assert _clones() == []
    assert (source / "file").read_text() == "from the host\n"
