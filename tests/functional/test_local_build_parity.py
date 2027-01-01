"""pynixd's sandbox builds what the daemon builds (`docs/design/builder.md`, proof 5).

The same two derivations build once with `BuildDerivation` on the `pynixd`
route and once on the `daemon` route, each into a fresh test store. The
output's NAR hash, the `ValidPaths` and `Refs` rows and the build log lines
must be equal. `registrationTime` and the row ids differ by nature.
"""

from __future__ import annotations

import base64
import contextlib
import fcntl
import hashlib
import io
import json
import os
import re
import tarfile
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import pytest
from aiohttp import web
from prometheus_client import REGISTRY

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import local_store_for
from pynixd_store import native
from pynixd_store.create_store import open_local_store
from pynixd_store.deferred_optimise import DeferredOptimiser
from pynixd_store.engine import StoreEngine
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.nar_fs import dump_path
from pynixd_store.store_layout import StoreLayout
from pynixd_store.utils import nix32_decode
from tests._conftest import planner
from tests._conftest.census import descendants
from tests._conftest.config import NIX_FLOOR_BIN, NIX_GIT_BIN
from tests._conftest.constants import _NO_PROBE_FEATURE_MATRIX
from tests._conftest.metrics import fallthroughs
from tests._conftest.nix_config import for_test_store
from tests._conftest.postgres import lane_processes, store_rows
from tests._conftest.reference_daemon import nix_daemon
from tests._conftest.rust import BACKENDS
from tests._conftest.sides import Side
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable, Mapping

DEP = (
    'derivation { name = "parity-dep"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo dep > $out" ]; }'
)
# A reference to the dependency, a reference to itself, a carriage return and stderr.
TOP = (
    f"let dep = {DEP}; in "
    'derivation { name = "parity-top"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo one; printf \'50%%\\r100%%\\n\'; echo two >&2; printf tail; echo ${dep} $out > $out" ]; }'
)


def _script(name: str, body: str) -> str:
    return (
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f"args = [ (builtins.toFile \"{name}.sh\" ''\n{body}\n'') ]; }}"
    )


# More lines than `log-lines` keeps, a `@nix` line after each, and a last line that no newline ends.
FAILS = _script(
    "parity-fails",
    """i=0
while [ $i -lt 30 ]; do echo line $i; echo '@nix {"action":"setPhase","phase":"p"}'; i=$((i+1)); done
printf partial
exit 3""",
)

# Each `@nix` action an untrusted builder may send, and lines `handleJSONLogMessage` refuses.
JSON = _script(
    "parity-json",
    """echo before
echo '@nix {"action":"setPhase","phase":"buildPhase"}'
echo '@nix {"action":"msg","level":0,"msg":"builder says hi"}'
echo '@nix {"action":"msg","level":7,"msg":"too quiet"}'
echo '@nix {"action":"start","id":5,"type":105,"level":0,"text":"not a transfer"}'
echo '@nix {"action":"start","id":6,"type":101,"level":0,"text":"downloading","fields":["u"]}'
echo '@nix {"action":"result","id":6,"type":105,"fields":[1,2,0,0]}'
echo '@nix {"action":"stop","id":6}'
echo '@nix {"action":"msg","level":"loud","msg":"x"}'
echo '@nix {"action":"dance"}'
echo '@nix {bad'
echo after
echo done > $out""",
)
BAD_JSON = "bad JSON log message from the derivation builder: "

FAKE_HASH = "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="


def _fod(name: str, mode: str, command: str, output_hash: str = FAKE_HASH) -> str:
    return (
        f"let dep = {DEP}; in "
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f'args = [ "-c" "{command}" ]; outputHashMode = "{mode}"; outputHashAlgo = "sha256"; '
        f'outputHash = "{output_hash}"; }}'
    )


FOD_FLAT = _fod("parity-fod-flat", "flat", "echo flat > $out")
# A self-reference moves the output to its real path, so `rewriteOutput` changes its content.
FOD_SELF = _fod("parity-fod-self", "recursive", "echo $out > $out")
FOD_DEP = "parity-fod-dep", "recursive", "echo ${dep} > $out"


def _rows(root: Path) -> tuple[list[tuple[Any, ...]], list[tuple[str, str]]]:
    valid = store_rows(
        root / "nix/var/nix/db/db.sqlite",
        "SELECT path, hash, narSize, deriver, ultimate, sigs, ca FROM ValidPaths ORDER BY path",
    )
    refs = store_rows(
        root / "nix/var/nix/db/db.sqlite",
        "SELECT a.path, b.path FROM Refs JOIN ValidPaths a ON a.id = referrer "
        "JOIN ValidPaths b ON b.id = reference ORDER BY a.path, b.path",
    )
    return valid, refs


def _without_times(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _without_times(v) for k, v in value.items() if k != "registrationTime"}
    if isinstance(value, list):
        return [_without_times(v) for v in value]
    return value


@contextlib.asynccontextmanager
async def _serve(
    tmp_path: Path,
    route: Side,
    *,
    experimental_features: tuple[str, ...] = (),
    diff_hook: Path | None = None,
    post_build_hook: Path | None = None,
    config_file: bool = False,
    settings: Mapping[str, Any] | None = None,
    **spec_args: Any,
) -> AsyncIterator[tuple[str, Path]]:
    """A fresh store that *route* answers: its URL and its root. *spec_args* go to `make_test_spec`.

    *settings* are the store's own, by their `NixConfig` field names.

    With *config_file*, the daemon reads the store's settings from a file named by `NIX_USER_CONF_FILES`, and
    its environment holds no `NIX_CONFIG`.
    """
    root = tmp_path / route.name / "store"
    socket = tmp_path / f"{route.name}.sock"
    nix_config = for_test_store(substituters=(), experimental_features=experimental_features)
    if diff_hook is not None:
        nix_config.run_diff_hook = True
        nix_config.diff_hook = str(diff_hook)
    if post_build_hook is not None:
        nix_config.post_build_hook = str(post_build_hook)
    for name, value in (settings or {}).items():
        setattr(nix_config, name, value)
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        nix_config=nix_config,
        **spec_args,
    )
    if config_file and spec.extra_env is not None:
        if "cgroups" not in (nix_config.experimental_features or ()) and nix_config.use_cgroups is None:
            # The file replaces the host's features, and a host's `use-cgroups = true` then fails the daemon (#1746).
            nix_config.use_cgroups = False
        conf = tmp_path / f"{route.name}.conf"
        conf.write_text(nix_config.to_nix_conf() + "\n")
        del spec.extra_env["NIX_CONFIG"]
        spec.extra_env["NIX_USER_CONF_FILES"] = str(conf)
        # The file holds the settings now: the store puts `nix_config` into the daemon's NIX_CONFIG.
        spec.nix_config = None
    if route is Side.daemon:
        async with nix_daemon(spec) as daemon_socket:
            yield f"unix://{daemon_socket}?root={root}", root
        return
    async with Server(
        stores={StoreId("local"): local_store_for(spec)}, unix_path=socket, ssh_port=None, http_port=None
    ):
        yield f"unix://{socket}?root={root}", root


async def _build(tmp_path: Path, route: Side) -> dict[str, Any]:
    async with _serve(tmp_path, route) as (url, root):
        _rc, out, err, _both = await run_subproc(
            [
                NIX_BIN,
                "build",
                "--store",
                url,
                "--impure",
                "--no-link",
                "--print-out-paths",
                "--print-build-logs",
                "--expr",
                TOP,
            ]
        )
        top = out.strip()
        _rc, info, _err, _both = await run_subproc([NIX_BIN, "path-info", "--store", url, "--json", "--recursive", top])
    valid, refs = _rows(root)
    return {
        "top": top,
        "info": _without_times(json.loads(info)),
        "valid": valid,
        "refs": refs,
        "log": [line for line in err.splitlines() if line.startswith("parity-")],
    }


GC_SYNC = "/gc-sync"
# `gc-concurrent.sh` of Nix: the builder waits on a fifo while the collector runs.
GC_MID_BUILD = _script(
    "parity-gc-mid-build",
    f"""echo > {GC_SYNC}/started
read go < {GC_SYNC}/go
echo done > $out""",
)


async def _collected_mid_build(tmp_path: Path, route: Side) -> tuple[int, int, str]:
    """The build's exit code, and whether its derivation is still valid after a collection ran under it."""
    sync = tmp_path / f"{route.name}-sync"
    sync.mkdir()
    for name in ("started", "go"):
        os.mkfifo(sync / name)
    nix_store = NIX_BIN.with_name("nix-store")
    async with _serve(tmp_path, route) as (url, _root):
        # Another process instantiates it, so no root of the realising client holds the derivation.
        _rc, drv, _err, _both = await run_subproc(
            [NIX_BIN, "eval", "--store", url, "--impure", "--raw", "--expr", f"({GC_MID_BUILD}).drvPath"]
        )
        drv = drv.strip()
        realise = [nix_store, "--store", url, "--realise", drv, "--option", "extra-sandbox-paths", f"{GC_SYNC}={sync}"]
        built: list[tuple[int, str, str, str]] = []

        async def build() -> None:
            built.append(await run_subproc(realise, expected_retcode=None))

        started = os.open(sync / "started", os.O_RDONLY | os.O_NONBLOCK)
        # Open until the build ends: a FIFO that nobody holds open loses what was written to it, and the builder may
        # open its end after the write.
        go = os.open(sync / "go", os.O_RDWR)
        try:
            async with anyio.create_task_group() as tg:
                tg.start_soon(build)
                with anyio.fail_after(60):
                    await anyio.wait_readable(started)
                await run_subproc([NIX_BIN, "store", "gc", "--store", url])
                os.write(go, b"\n")
        finally:
            os.close(go)
            os.close(started)
        valid, _out, _err, _both = await run_subproc(
            [nix_store, "--store", url, "--check-validity", drv], expected_retcode=None
        )
    rc, _out, _err, both = built[0]
    return rc, valid, both


async def test_a_collection_keeps_what_a_running_build_needs(tmp_path: Path) -> None:
    """A build roots its derivation (`derivation-building-goal.cc:44`), as `gc-concurrent.sh:31` checks."""
    for route in (Side.pynixd, Side.daemon):
        rc, valid, both = await _collected_mid_build(tmp_path, route)
        assert (route, rc, valid) == (route, 0, 0), both


async def test_pynixd_builds_what_the_daemon_builds(tmp_path: Path) -> None:
    here = await _build(tmp_path, Side.pynixd)
    there = await _build(tmp_path, Side.daemon)

    assert here["top"] == there["top"]
    assert here["info"] == there["info"]
    assert here["valid"] == there["valid"]
    assert here["refs"] == there["refs"]
    assert here["log"] == there["log"]
    assert any(line.endswith("100%") for line in here["log"]), here["log"]


FOO = _script("parity-foo", "echo FOO\necho > $out")


async def _stored_log(tmp_path: Path, route: Side) -> str:
    async with _serve(tmp_path, route) as (url, _root):
        _rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", "--expr", FOO]
        )
        _rc, log, _err, _both = await run_subproc([NIX_BIN.with_name("nix-store"), "--store", url, "-l", out.strip()])
    return log


async def test_a_stored_build_log_holds_what_the_builder_wrote(tmp_path: Path) -> None:
    """The builder's terminal is raw (`derivation-builder.cc:980`), so `logging.sh:10` reads `FOO` back."""
    for route in (Side.pynixd, Side.daemon):
        assert (route, await _stored_log(tmp_path, route)) == (route, "FOO\n")


async def _unkept_log(tmp_path: Path, route: Side) -> int:
    async with _serve(tmp_path, route) as (url, _root):
        _rc, out, _err, _both = await run_subproc(
            [
                *(NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"),
                *("--option", "keep-build-log", "false", "--expr", FOO),
            ]
        )
        rc, _log, _err, _both = await run_subproc([NIX_BIN, "log", "--store", url, out.strip()], expected_retcode=None)
    return rc


async def test_keep_build_log_false_stores_no_log(tmp_path: Path) -> None:
    """`LogFile::LogFile` (`derivation-building-goal.cc:1184`) opens nothing without `keep-build-log`."""
    for route in (Side.pynixd, Side.daemon):
        assert (route, await _unkept_log(tmp_path, route)) == (route, 1)


SILENT = _script("parity-silent", "echo > $out")


async def _silent_log(tmp_path: Path, route: Side) -> tuple[int, str]:
    async with _serve(tmp_path, route) as (url, _root):
        _rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", "--expr", SILENT]
        )
        rc, log, _err, _both = await run_subproc([NIX_BIN, "log", "--store", url, out.strip()], expected_retcode=None)
    return rc, log


async def test_a_build_that_writes_nothing_keeps_an_empty_log(tmp_path: Path) -> None:
    """`openLogFile` (`derivation-building-goal.cc:793`) opens the file before a line arrives: `logging.sh:28`."""
    for route in (Side.pynixd, Side.daemon):
        assert (route, await _silent_log(tmp_path, route)) == (route, (0, ""))


async def _fail(tmp_path: Path, route: Side) -> list[str]:
    async with _serve(tmp_path, route) as (url, _root):
        _rc, _out, err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", FAILS], expected_retcode=1
        )
    return _errors(err)


async def test_a_failed_build_says_what_the_daemon_says(tmp_path: Path) -> None:
    """`fixupBuilderFailureErrorMessage`: the reason, the outputs, the last `log-lines` lines, `nix log`."""
    here = await _fail(tmp_path, Side.pynixd)
    there = await _fail(tmp_path, Side.daemon)

    assert here == there
    assert any("Last 25 log lines:" in line for line in here), here
    assert any(line.rstrip().endswith("> partial") for line in here), here
    assert not any("@nix" in line for line in here), here


NO_BUILDER = 'derivation { name = "parity-no-builder"; system = builtins.currentSystem; builder = "not-a-real-file"; }'


async def _no_builder(tmp_path: Path, route: Side) -> list[str]:
    async with _serve(tmp_path, route) as (url, _root):
        _rc, _out, err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", NO_BUILDER], expected_retcode=1
        )
    return _errors(err)


async def test_a_builder_that_does_not_exist_fails_as_the_builder(tmp_path: Path) -> None:
    """`runChild` (`derivation-builder.cc:1377`) logs a failed `execve` and exits 1, as `check.sh:205` reads."""
    here = await _no_builder(tmp_path, Side.pynixd)
    there = await _no_builder(tmp_path, Side.daemon)

    assert here == there
    assert any("failed with exit code 1" in line for line in here), here


async def _floating_fetchurl(tmp_path: Path, route: Side) -> list[str]:
    fetched = tmp_path / "fetched"
    fetched.write_text("never read\n")
    expr = (
        'builtins.derivation { name = "nix-cache-info"; system = builtins.currentSystem; '
        f'builder = "builtin:fetchurl"; url = "file://{fetched}"; outputHashMode = "flat"; }}'
    )
    async with _serve(tmp_path, route) as (url, _root):
        _rc, _out, err, _both = await run_subproc(
            [
                *(NIX_BIN, "build", "--store", url, "--impure", "--no-link"),
                *("--extra-experimental-features", "ca-derivations", "--expr", expr),
            ],
            expected_retcode=1,
        )
    return _errors(err)


async def test_a_fetchurl_with_no_fixed_output_fails_in_nix_words(tmp_path: Path) -> None:
    """`fetchurl.sh:90`: `builtinFetchurl` (`builtins/fetchurl.cc:28`) refuses an output that is not fixed."""
    here = await _floating_fetchurl(tmp_path, Side.pynixd)
    there = await _floating_fetchurl(tmp_path, Side.daemon)

    assert here == there
    assert any("must be a fixed-output or impure derivation" in line for line in here), here


async def _from_another_store_dir(tmp_path: Path, route: Side) -> tuple[int, str, str]:
    """A fixed output that only a cache of `/fnord/store` holds, and a URL that names no file."""
    content = tmp_path / "fetched"
    content.write_text("held by a cache of another store directory\n")
    other = f"file://{tmp_path / route.name}-fnord?store=/fnord/store"
    await run_subproc([NIX_BIN, "--store", other, "store", "add-file", str(content)])
    sha256 = hashlib.sha256(content.read_bytes()).hexdigest()
    expr = f'import <nix/fetchurl.nix> {{ url = "file:///no-such-dir/fetched"; sha256 = "{sha256}"; }}'
    async with _serve(tmp_path, route) as (url, root):
        rc, out, _err, both = await run_subproc(
            [
                *(NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"),
                *("--option", "substituters", other, "--expr", expr),
            ],
            expected_retcode=None,
        )
        fetched = (root / out.strip().removeprefix("/")).read_text() if rc == 0 else both
    return rc, out.strip(), fetched


async def test_a_fixed_output_substitutes_from_a_cache_of_another_store_directory(tmp_path: Path) -> None:
    """`fetchurl.sh:47`: the path is made again for the cache's store directory (`substitution-goal.cc:66`)."""
    for route in (Side.pynixd, Side.daemon):
        rc, out, fetched = await _from_another_store_dir(tmp_path, route)
        assert (route, rc) == (route, 0), fetched
        assert fetched == "held by a cache of another store directory\n"
        assert out.startswith("/nix/store/") and out.endswith("-fetched")


async def _json(tmp_path: Path, route: Side) -> list[str]:
    async with _serve(tmp_path, route) as (url, _root):
        _rc, _out, err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-build-logs", "--expr", JSON]
        )
    # NIX-DEVIATION (#27) in `jsonlog.handle`: the parse error's own words differ.
    return [line.split(BAD_JSON, 1)[0] + BAD_JSON if BAD_JSON in line else line for line in err.splitlines()]


async def test_a_builders_json_lines_reach_the_client_as_the_daemon_sends_them(tmp_path: Path) -> None:
    here = await _json(tmp_path, Side.pynixd)
    there = await _json(tmp_path, Side.daemon)

    assert here == there
    assert "builder says hi" in here, here
    assert not any("too quiet" in line or "not a transfer" in line for line in here), here


def _probe(top: str, dep: str) -> str:
    """What the build sees of `/top`, of its store path and of the dependency only its closure brings."""
    checks = "; ".join(f"if [ -e {p} ]; then echo yes; else echo no; fi" for p in ("/top", top, dep))
    return (
        'derivation { name = "parity-probe"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f'args = [ "-c" "({checks}) > $out" ]; }}'
    )


async def _sandbox_closure(tmp_path: Path, route: Side) -> tuple[int, str]:
    async with _serve(tmp_path, route) as (url, root):
        build = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"]
        _rc, top, _err, _both = await run_subproc([*build, "--expr", TOP])
        top = top.strip()
        _rc, dep, _err, _both = await run_subproc([NIX_BIN, "path-info", "--store", url, "--expr", DEP, "--impure"])
        probe_expr = _probe(top, dep.strip())
        # Optional: a source names a host path, and this store's files are under its root.
        rc, probe, err, _both = await run_subproc(
            [*build, "--option", "extra-sandbox-paths", f"/top={top}?", "--expr", probe_expr], expected_retcode=None
        )
        return rc, (root / probe.strip().lstrip("/")).read_text() if rc == 0 else err


async def test_a_sandbox_path_in_the_store_brings_its_closure(tmp_path: Path) -> None:
    """`DerivationBuildingGoal` binds the closure of each store path `sandbox-paths` names.

    NIX-DEFECT (#23) in `local._binds`: the daemon binds the closure from the
    store path, which a store at `?root=` does not have (Lillecarl/nix#392).
    """
    here = await _sandbox_closure(tmp_path, Side.pynixd)
    there = await _sandbox_closure(tmp_path, Side.daemon)

    # `/top` names a host path that this store does not have; its closure is in the store.
    assert here == (0, "no\nyes\nyes\n")
    assert there[0] == 1
    assert "-parity-dep" in there[1] and "No such file or directory" in there[1], there[1]


def _errors(err: str) -> list[str]:
    lines = err.splitlines()
    return lines[next(i for i, line in enumerate(lines) if line.startswith("error:")) :]


async def _fixed(tmp_path: Path, route: Side) -> dict[str, Any]:
    errors: dict[str, list[str]] = {}
    async with _serve(tmp_path, route) as (url, root):

        async def build(expr: str) -> list[str]:
            _rc, _out, err, _both = await run_subproc(
                [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", expr], expected_retcode=1
            )
            return _errors(err)

        errors["flat"] = await build(FOD_FLAT)
        errors["self"] = await build(FOD_SELF)
        errors["dep"] = await build(_fod(*FOD_DEP))
        got = next(line.split()[-1] for line in errors["dep"] if line.strip().startswith("got:"))
        # The right hash: the path the mismatch registered is valid, and the reference still fails the build.
        errors["dep-right"] = await build(_fod(*FOD_DEP, output_hash=got))
    valid, refs = _rows(root)
    return {"errors": errors, "valid": valid, "refs": refs}


async def test_a_fixed_output_with_the_wrong_hash_stays_valid_under_its_real_one(tmp_path: Path) -> None:
    """`registerOutputs` registers a content-addressed output before `checkOutputs` refuses it."""
    here = await _fixed(tmp_path, Side.pynixd)
    there = await _fixed(tmp_path, Side.daemon)

    assert here["errors"] == there["errors"]
    assert here["valid"] == there["valid"]
    assert here["refs"] == there["refs"]
    assert all(any("hash mismatch" in line for line in here["errors"][k]) for k in ("flat", "self", "dep")), here
    assert any("must not reference store paths" in line for line in here["errors"]["dep-right"]), here
    names = [row[0].split("-", 1)[1] for row in here["valid"]]
    assert {"parity-fod-flat", "parity-fod-self", "parity-fod-dep", "parity-dep"} <= set(names), names


TWINS = (
    'derivation { name = "parity-twins"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'outputs = [ "out" "dev" ]; args = [ "-c" "echo twin > $out; echo twin > $dev" ]; }'
)


async def _optimised(tmp_path: Path, route: Side, *, optimise: bool) -> dict[str, Any]:
    base = tmp_path / f"o{int(optimise)}"
    base.mkdir(exist_ok=True)
    async with _serve(base, route) as (url, root):
        flags = ["--option", "auto-optimise-store", "true"] if optimise else []
        _rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", *flags, "--expr", TWINS]
        )
    store = root / "nix/store"
    links = {entry.stat().st_ino for entry in (store / ".links").iterdir()} if (store / ".links").exists() else set()
    outputs = {}
    for path in out.split():
        st = (store / path.rsplit("/", 1)[-1]).lstat()
        outputs[path.rsplit("/", 1)[-1].split("-", 1)[1]] = (st.st_nlink, st.st_ino in links)
    return outputs


async def test_auto_optimise_store_links_the_outputs_of_a_build(tmp_path: Path) -> None:
    """`registerOutputs` calls `optimisePath` (`derivation-builder.cc:1600`) on each output it registers."""
    for optimise in (True, False):
        here = await _optimised(tmp_path, Side.pynixd, optimise=optimise)
        there = await _optimised(tmp_path, Side.daemon, optimise=optimise)
        assert here == there, optimise
        expected = (3, True) if optimise else (1, False)
        assert here == {"parity-twins": expected, "parity-twins-dev": expected}, here


@pytest.mark.parametrize(("expr", "code"), [(TWINS, 0), (FOD_FLAT, 1)], ids=["built", "wrong-hash"])
async def test_a_build_registers_its_links_with_its_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, expr: str, code: int
) -> None:
    """One write transaction for both. An output with the wrong hash is registered before the build fails."""
    names: list[str] = []
    run_write = LocalStoreDB.run_write

    async def noted(self: LocalStoreDB, name: str, *args: Any, **kwargs: Any) -> Any:
        names.append(name)
        return await run_write(self, name, *args, **kwargs)

    monkeypatch.setattr(LocalStoreDB, "run_write", noted)
    async with _serve(tmp_path, Side.pynixd, settings={"auto_optimise_store": True}) as (url, root):
        await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", expr], expected_retcode=code
        )
    assert "register_valid_paths" in names
    assert "LinkTables.record" not in names
    links = root / "nix/store/.links"
    entries = {entry.lstat().st_ino: nix32_decode(entry.name) for entry in links.iterdir()}
    rows = store_rows(root / "nix/var/nix/db/db.sqlite", "SELECT inode, digest FROM PynixdLink")
    assert {inode: bytes(digest) for inode, digest in rows} == entries
    content = b"twin\n" if code == 0 else b"flat\n"
    assert content in {entry.read_bytes() for entry in links.iterdir()}


async def test_deferred_optimise_links_the_outputs_after_the_build_answers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """nixidae/nixidae#2203: the build queues its outputs in its registration, and the pass links them later."""
    # The worker never wakes, so the test sees the queue as the build left it.
    monkeypatch.setattr(DeferredOptimiser, "wake", lambda _self: None)
    # SQLite in each lane: the pass below opens the store's `db.sqlite` itself.
    async with _serve(
        tmp_path, Side.pynixd, settings={"auto_optimise_store": True}, deferred_optimise=True, postgres=None
    ) as (url, root):
        _rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", "--expr", TWINS]
        )
    built = sorted(out.split())
    store = root / "nix/store"
    files = [store / path.rsplit("/", 1)[-1] for path in built]
    queued = store_rows(root / "nix/var/nix/db/db.sqlite", "SELECT path FROM PynixdOptimiseQueue ORDER BY path")
    assert [row[0] for row in queued] == built
    assert [file.lstat().st_nlink for file in files] == [1, 1]

    layout = StoreLayout.chroot(root)
    big_lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.34.0")
    try:
        engine = StoreEngine(layout, writes=True, read_config=_no_config, on_change=lambda _: None, name="test")
        async with await LocalStoreDB.open(layout) as engine.db, engine.roots:
            await DeferredOptimiser(engine).drain()
    finally:
        os.close(big_lock)
    assert [file.lstat().st_nlink for file in files] == [3, 3]
    assert store_rows(root / "nix/var/nix/db/db.sqlite", "SELECT path FROM PynixdOptimiseQueue") == []


async def _no_config() -> dict[str, Any]:
    raise AssertionError("the deferred pass reads no Nix setting")


PLACEHOLDERS = (
    'derivation { name = "parity-placeholders"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'outputs = [ "out" "dev" ]; foo = builtins.placeholder "dev"; passAsFile = [ "bar" ]; '
    'bar = builtins.placeholder "out"; '
    'args = [ "-c" "read -r bar < $barPath; echo $foo $bar > ${builtins.placeholder "out"}; echo dev > $dev" ]; }'
)


async def _placeholders(tmp_path: Path, route: Side) -> tuple[int, dict[str, str]]:
    async with _serve(tmp_path, route) as (url, root):
        rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", "--expr", PLACEHOLDERS],
            expected_retcode=None,
        )
        return rc, {p: (root / p.lstrip("/")).read_text() for p in out.split()}


async def test_an_output_placeholder_reaches_the_builder_as_its_path(tmp_path: Path) -> None:
    """`inputRewrites` (`derivation-builder.cc:435`) in the arguments, the environment and `passAsFile`."""
    here = await _placeholders(tmp_path, Side.pynixd)
    there = await _placeholders(tmp_path, Side.daemon)

    assert here == there
    assert here[0] == 0, here
    dev = next(p for p in here[1] if p.endswith("-dev"))
    out = next(p for p in here[1] if not p.endswith("-dev"))
    assert here[1][out] == f"{dev} {out}\n", here


# Busybox `sh` has no `declare`, so the build copies both files out: the daemon's are the reference.
STRUCTURED = r"""derivation {
  name = "parity-structured"; system = builtins.currentSystem; builder = "/bin/sh";
  __structuredAttrs = true;
  args = [ "-c" ''
    copy() { while IFS= read -r line || [ -n "$line" ]; do printf '%s\n' "$line"; done < "$1"; }
    { copy "$NIX_ATTRS_SH_FILE"; copy "$NIX_ATTRS_JSON_FILE"; } > ${builtins.placeholder "out"}
  '' ];
  int = 123456789; big = 1099511627783; neg = -5; yes = true; no = false; nothing = null;
  list = [ "a" "it's" "\"" 1 null ]; mixed = [ "a" [ "b" ] ];
  hardening = { format = true; fortify = false; }; outer.inner = [ 1 2 3 ];
  text = "tab\tnewline\nunicode é"; dest = "${builtins.placeholder "out"}/foo";
  "foo bar" = "BAD"; "1foobar" = "BAD";
  pi = 3.14; whole = 2.0; tiny = 1.0e-5; small = 0.0001; near = 0.99999999; half = -2.5;
  single = 16777217.5; floats = [ 1.5 2.0 ]; scaled = { a = 3.0; b = 0.1; };
  edge = 2147483647.0; above = 2147483648.0; huge = 1.0e15; below = -3.0e9; beyond = 1.0e39;
  huges = [ 1.0e15 ]; byname = { h = 1.0e15; };
}"""


async def _structured(tmp_path: Path, route: Side) -> tuple[int, list[str]]:
    async with _serve(tmp_path, route) as (url, root):
        rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", "--expr", STRUCTURED],
            expected_retcode=None,
        )
        return rc, [(root / p.lstrip("/")).read_text() for p in sorted(out.split())]


async def test_structured_attrs_reach_the_builder_as_the_daemon_writes_them(tmp_path: Path) -> None:
    """`prepareStructuredAttrs` and `writeShell` (`parsed-derivations.cc`), each placeholder rewritten.

    `writeShell` declares a float only when its single-precision value is whole (`parsed-derivations.cc:131`).
    """
    before = fallthroughs("BuildDerivation")
    here = await _structured(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox builds parity-structured"
    there = await _structured(tmp_path, Side.daemon)

    assert here == there
    assert here[0] == 0, here
    assert any("declare -A outputs=" in text for text in here[1]), here


_COPY = """copy() { while IFS= read -r line || [ -n "$line" ]; do printf '%s\\n' "$line"; done < "$1"; }"""
# `dep.drvPath` puts the derivation's closure in the input closure, and `exportReferences` adds its outputs.
EXPORTS = {
    "plain": f"""let dep = {DEP}; in derivation {{
  name = "parity-export"; system = builtins.currentSystem; builder = "/bin/sh";
  exportReferencesGraph = [ "graph" dep "drv.graph" dep.drvPath ];
  args = [ "-c" ''{_COPY}
    {{ copy graph; copy drv.graph; }} > $out'' ];
}}""",
    "structured": f"""let dep = {DEP}; in derivation {{
  name = "parity-export-structured"; system = builtins.currentSystem; builder = "/bin/sh";
  __structuredAttrs = true; exportReferencesGraph.closure = [ dep [ dep.drvPath ] ];
  args = [ "-c" ''{_COPY}
    {{ copy "$NIX_ATTRS_SH_FILE"; copy "$NIX_ATTRS_JSON_FILE"; }} > ${{builtins.placeholder "out"}}'' ];
}}""",
}
EXPORT_REJECTED = (
    f"let dep = {DEP}; in "
    'derivation { name = "parity-export-rejected"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'exportReferencesGraph = [ "graph" (builtins.unsafeDiscardStringContext "${dep}") ]; '
    'args = [ "-c" "echo > $out" ]; }'
)


async def _exported(tmp_path: Path, route: Side) -> dict[str, Any]:
    results: dict[str, Any] = {}
    async with _serve(tmp_path, route) as (url, root):
        for name, expr in EXPORTS.items():
            rc, out, _err, _both = await run_subproc(
                [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", "--expr", expr],
                expected_retcode=None,
            )
            results[name] = rc, [(root / p.lstrip("/")).read_text() for p in out.split()]
        _rc, _out, err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", EXPORT_REJECTED], expected_retcode=1
        )
        results["rejected"] = _errors(err)
    return results


async def test_export_references_graph_reaches_the_builder_as_the_daemon_writes_it(tmp_path: Path) -> None:
    """`exportReferences` (`store-api.cc:830`) as `makeValidityRegistration` and as `pathInfoToJSON`."""
    here = await _exported(tmp_path, Side.pynixd)
    there = await _exported(tmp_path, Side.daemon)

    assert here == there
    assert here["plain"][0] == here["structured"][0] == 0, here
    assert "-parity-dep.drv\n" in here["plain"][1][0], here
    assert '"closureSize":' in here["structured"][1][0], here
    assert any("cannot export references of path" in line for line in here["rejected"]), here


EXPORT_INSIDE = f"""let dep = {DEP}; in derivation {{
  name = "parity-export-inside"; system = builtins.currentSystem; builder = "/bin/sh";
  exportReferencesGraph = [ "graph" "${{dep}}/bin/cat" ];
  args = [ "-c" ''{_COPY}
    copy graph > $out'' ];
}}"""


# The export of a content-addressed input: a placeholder stands for its path until it is built.
EXPORT_PLACEHOLDER = f"""let dep = derivation {{
  name = "parity-ca-dep"; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" "echo dep > $out" ];
  __contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";
}}; in derivation {{
  name = "parity-export-placeholder"; system = builtins.currentSystem; builder = "/bin/sh";
  exportReferencesGraph = [ "graph" dep ];
  args = [ "-c" ''{_COPY}
    copy graph > $out'' ];
}}"""


async def _exported_one(tmp_path: Path, route: Side, expr: str, *features: str) -> tuple[int, list[str]]:
    async with _serve(tmp_path, route, experimental_features=features) as (url, root):
        common = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"]
        rc, out, _err, _both = await run_subproc(
            [*common, "--extra-experimental-features", " ".join(features), "--expr", expr], expected_retcode=None
        )
        return rc, [(root / p.lstrip("/")).read_text() for p in out.split()]


async def test_an_export_of_a_path_inside_a_store_path_builds_as_the_daemon_builds_it(tmp_path: Path) -> None:
    """`toStorePath` (`derivation-options.cc:174`) takes the store path that holds it. NixOS's closure-info names
    `.../coreutils-9.11/bin/cat`, and pynixd refused it, so no NixOS system built on a daemonless store."""
    before = fallthroughs("BuildDerivation")
    here = await _exported_one(tmp_path, Side.pynixd, EXPORT_INSIDE)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox builds parity-export-inside"
    there = await _exported_one(tmp_path, Side.daemon, EXPORT_INSIDE)

    assert here == there
    assert here[0] == 0, here
    assert "-parity-dep\n" in here[1][0], here


async def test_an_export_of_a_content_addressed_input_builds_as_the_daemon_builds_it(tmp_path: Path) -> None:
    """The option holds the input's placeholder (`derivation-options.cc:127`), which is no path in the store."""
    here = await _exported_one(tmp_path, Side.pynixd, EXPORT_PLACEHOLDER, "ca-derivations")
    there = await _exported_one(tmp_path, Side.daemon, EXPORT_PLACEHOLDER, "ca-derivations")

    assert here == there
    assert here[0] == 0, here
    assert "-parity-ca-dep\n" in here[1][0], here


MID = (
    f"let dep = {DEP}; in "
    'derivation { name = "parity-mid"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo ${dep} > $out" ]; }'
)


def _checked(name: str, attrs: str, command: str = "echo ${mid} $out > $out") -> str:
    """A build that refers to `mid` (and through it `dep`) and to itself, under the output checks *attrs*."""
    return (
        f"let dep = {DEP}; mid = {MID}; in "
        f'derivation {{ name = "parity-{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f'args = [ "-c" "{command}" ]; {attrs} }}'
    )


CHECKED = {
    # Only the recursive checks ignore a self-reference (`ignoreSelfRefs`).
    "allowed-not-self": "allowedReferences = [ mid ];",
    "allowed-self": 'allowedReferences = [ "out" mid ]; disallowedReferences = [ dep ];',
    "allowed-empty": "allowedReferences = [ ];",
    "disallowed": "disallowedReferences = [ mid ];",
    "requisites-ok": "allowedRequisites = [ mid dep ];",
    "requisites": "allowedRequisites = [ mid ];",
    "disallowed-requisites": "disallowedRequisites = [ dep ];",
    "unknown-output": 'allowedReferences = [ mid "dev" "bin" ];',
}
# Structured attrs check per output and ignore no self-reference; `$out` is not in the environment.
STRUCTURED_CHECKED = {
    "s-allowed-self": 'outputChecks.out.allowedReferences = [ "out" mid ];',
    "s-requisites-self": "outputChecks.out.allowedRequisites = [ mid dep ];",
    "s-requisites-ok": 'outputChecks.out.allowedRequisites = [ "out" mid dep ];',
    "s-max-size": "outputChecks.out.maxSize = 10;",
    "s-max-closure": "outputChecks.out = { maxSize = 100000; maxClosureSize = 100; };",
    "s-other-output": "outputChecks.dev.allowedReferences = [ ];",
    "s-discard": "unsafeDiscardReferences.out = true; outputChecks.out.allowedReferences = [ ];",
}
_STRUCTURED_COMMAND = 'echo ${mid} ${builtins.placeholder "out"} > ${builtins.placeholder "out"}'


async def _output_checks(tmp_path: Path, route: Side) -> dict[str, Any]:
    results: dict[str, Any] = {}
    async with _serve(tmp_path, route) as (url, root):
        exprs = {name: _checked(name, attrs) for name, attrs in CHECKED.items()} | {
            name: _checked(name, f"__structuredAttrs = true; {attrs}", _STRUCTURED_COMMAND)
            for name, attrs in STRUCTURED_CHECKED.items()
        }
        for name, expr in exprs.items():
            rc, _out, err, _both = await run_subproc(
                [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", expr],
                expected_retcode=None,
            )
            results[name] = (rc, _errors(err) if rc else [])
    valid, refs = _rows(root)
    return {"results": results, "valid": valid, "refs": refs}


async def test_output_checks_refuse_what_the_daemon_refuses(tmp_path: Path) -> None:
    """`checkOutputs` (`derivation-check.cc:39`) after `registerOutputs` has described each output.

    `unsafeDiscardReferences` (`derivation-builder.cc:1174`) leaves the output with no references to check.
    """
    here = await _output_checks(tmp_path, Side.pynixd)
    there = await _output_checks(tmp_path, Side.daemon)

    assert here == there
    passed = {name for name, (rc, _errors) in here["results"].items() if rc == 0}
    assert passed == {
        "allowed-self",
        "requisites-ok",
        "s-allowed-self",
        "s-requisites-ok",
        "s-other-output",
        "s-discard",
    }, here["results"]
    assert any("is too large at" in line for line in here["results"]["s-max-size"][1]), here["results"]
    assert any("closure of path" in line for line in here["results"]["s-max-closure"][1]), here["results"]
    assert any("not a valid output" in line for line in here["results"]["unknown-output"][1]), here["results"]
    assert any("not allowed to refer" in line for line in here["results"]["disallowed-requisites"][1]), here


async def _signed(tmp_path: Path, route: Side, key: Path) -> list[tuple[Any, ...]]:
    async with _serve(tmp_path, route) as (url, root):
        build = [NIX_BIN, "build", "--store", url, "--impure", "--no-link"]
        await run_subproc([*build, "--option", "secret-key-files", str(key), "--expr", TOP])
        await run_subproc(
            [*build, "--option", "extra-secret-key-files", str(key), "--expr", FOD_FLAT], expected_retcode=1
        )
    return _rows(root)[0]


async def test_a_built_output_carries_the_signature_of_each_secret_key(tmp_path: Path) -> None:
    """`registerOutputs` calls `signPathInfo` (`derivation-builder.cc:1605`) for every output it registers."""
    key = tmp_path / "secret"
    _rc, secret, _err, _both = await run_subproc([NIX_BIN, "key", "generate-secret", "--key-name", "parity-1"])
    key.write_text(secret)
    here = await _signed(tmp_path, Side.pynixd, key)
    there = await _signed(tmp_path, Side.daemon, key)

    assert here == there
    sigs = {row[0].split("-", 1)[1]: row[5] for row in here if not row[0].endswith(".drv")}
    assert set(sigs) == {"parity-dep", "parity-top", "parity-fod-flat"}, sigs
    assert all(s and s.startswith("parity-1:") for s in sigs.values()), sigs


def _ca(name: str, command: str, mode: str = "recursive", outputs: str = '[ "out" ]') -> str:
    return (
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f'__contentAddressed = true; outputHashMode = "{mode}"; outputHashAlgo = "sha256"; '
        f'outputs = {outputs}; args = [ "-c" "{command}" ]; }}'
    )


# `out` refers to `dev`, so `dev` moves first and `out` gets its final hash; each refers to itself.
# `echo $out` puts the scratch path in the log. The inputs are floating as well: a flat file, and
# text with a reference.
CA_TOP = (
    "let dep = " + _ca("parity-ca-dep", "echo dep > $out") + "; "
    "flat = " + _ca("parity-ca-flat", "echo flat > $out", "flat") + "; "
    "text = "
    + _ca("parity-ca-text", "echo ${dep} > $out", "text")
    + "; in "
    + _ca(
        "parity-ca-top",
        "echo $out; echo $dev > $dev; echo ${dep} ${flat} ${text} $dev $out > $out",
        outputs='[ "out" "dev" ]',
    )
)


# Nix 2.34 keys a realisation by the derivation's hash, and its `outputPath` is a `ValidPaths` id.
TRACE = "SELECT drvPath, outputName, outputPath, signatures FROM BuildTraceV3 ORDER BY drvPath, outputName"
HASH_KEYED_TRACE = (
    "SELECT drvPath, outputName, ValidPaths.path, signatures FROM Realisations "
    "JOIN ValidPaths ON ValidPaths.id = Realisations.outputPath ORDER BY drvPath, outputName"
)


async def _floating(
    tmp_path: Path,
    route: Side,
    key: Path,
    nix_bin: Path = NIX_BIN,
    trace_query: str = TRACE,
    client_args: tuple[str, ...] = (),
) -> dict[str, Any]:
    # A store of Nix 2.34 keys its realisations by hash on SQLite alone.
    on_sqlite: dict[str, Any] = {"postgres": None} if trace_query == HASH_KEYED_TRACE else {}
    async with _serve(tmp_path, route, experimental_features=("ca-derivations",), nix_bin=nix_bin, **on_sqlite) as (
        url,
        root,
    ):
        _rc, out, err, _both = await run_subproc(
            [
                nix_bin,
                "build",
                "--store",
                url,
                "--extra-experimental-features",
                "ca-derivations",
                "--option",
                "secret-key-files",
                str(key),
                "--impure",
                "--no-link",
                "--print-out-paths",
                "--print-build-logs",
                *client_args,
                "--expr",
                CA_TOP,
            ]
        )
        paths = out.split()
        _rc, info, _err, _both = await run_subproc(
            [nix_bin, "path-info", "--store", url, "--json", "--recursive", *paths]
        )
    trace = store_rows(root / "nix/var/nix/db/db.sqlite", trace_query)
    valid, refs = _rows(root)
    return {
        "paths": paths,
        "info": _without_times(json.loads(info)),
        "valid": valid,
        "refs": refs,
        "trace": trace,
        "log": [line for line in err.splitlines() if line.startswith("parity-")],
    }


async def _floating_rebuilt(tmp_path: Path, route: Side) -> dict[str, Any]:
    """A check of a floating output that builds the same, one that differs, and a repair of a corrupt one."""
    seen: dict[str, Any] = {}
    async with _serve(tmp_path, route, experimental_features=("ca-derivations",)) as (url, root):
        store = root / "nix" / "store"

        async def run(step: str, *args: str) -> str:
            rc, out, err, _both = await run_subproc(
                [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", *args],
                expected_retcode=None,
            )
            seen[step] = {
                "rc": rc,
                "errors": _errors(err) if rc else [],
                "stderr": err.splitlines(),
                "store": sorted(p.name for p in store.iterdir() if not p.name.endswith((".drv", ".lock"))),
                "rows": _rows(root),
            }
            return out.strip()

        same = _ca("parity-floating-same", "echo same > $out")
        differs = _ca("parity-floating-differs", "read n < /proc/sys/kernel/random/uuid; echo $n > $out")
        path = await run("built", "--expr", same)
        await run("checked", "--rebuild", "--expr", same)
        await run("differs built", "--expr", differs)
        await run("differs checked", "--rebuild", "--expr", differs)
        await run("differs kept", "--rebuild", "--keep-failed", "--expr", differs)
        real = store / path.rsplit("/", 1)[-1]
        real.chmod(0o644)
        real.write_text("corrupt\n")
        real.chmod(0o444)
        await run("repaired", "--repair", "--expr", same)
        seen["contents"] = real.read_text()
    return seen


async def test_a_check_or_repair_of_a_floating_output_compares_with_its_realisation(tmp_path: Path) -> None:
    """A floating output's realisation names the path a check compares and a repair replaces (`derivation-goal.cc:93`).

    Two of Nix's answers are wrong, and pynixd's differ there alone. A check that builds something else passes
    (Lillecarl/nix#403), and a repair finds the output corrupt and leaves it so (Lillecarl/nix#400).
    """
    before = fallthroughs("BuildDerivation")
    here = await _floating_rebuilt(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "the daemon built a check or a repair of the pynixd route"
    there = await _floating_rebuilt(tmp_path, Side.daemon)

    for step in ("built", "checked"):
        assert here[step] == there[step], (step, here[step], there[step])
    kept = [name for name in here["differs kept"]["store"] if name.endswith(".check")]
    assert len(kept) == 1 and kept[0].endswith("-parity-floating-differs.check"), here["differs kept"]["store"]
    assert not any(name.endswith(".check") for name in there["differs kept"]["store"])
    # The random contents of `parity-floating-differs` give it a path of its own on each route.
    noisy = ("-parity-floating-differs", "-parity-floating-differs.check")
    for step in ("differs built", "differs checked", "differs kept", "repaired"):
        for seen in (here[step], there[step]):
            valid, refs = seen["rows"]
            seen["store"] = [name for name in seen["store"] if not name.endswith(noisy)]
            seen["rows"] = ([row for row in valid if not row[0].endswith(noisy)], refs)
        assert (here[step]["store"], here[step]["rows"]) == (there[step]["store"], there[step]["rows"]), step
    assert here["differs built"]["rc"] == there["differs built"]["rc"] == 0
    for step in ("differs checked", "differs kept"):
        assert there[step]["rc"] == 0, there[step]
        assert here[step]["rc"] == 1, here[step]
        assert any("may not be deterministic" in line for line in here[step]["errors"]), here[step]
    assert there["contents"] == "corrupt\n"
    assert here["contents"] == "same\n"


async def test_a_floating_output_lands_where_the_daemon_puts_it(tmp_path: Path) -> None:
    """`newInfoFromCA` (`derivation-builder.cc:1341`) and the realisations `registerOutputs` signs (`:1656`)."""
    key = tmp_path / "secret"
    _rc, secret, _err, _both = await run_subproc([NIX_BIN, "key", "generate-secret", "--key-name", "parity-1"])
    key.write_text(secret)
    before = fallthroughs("BuildDerivation")
    here = await _floating(tmp_path, Side.pynixd, key)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox builds every floating derivation"
    there = await _floating(tmp_path, Side.daemon, key)

    assert here["paths"] == there["paths"]
    assert here["info"] == there["info"]
    assert here["valid"] == there["valid"]
    assert here["refs"] == there["refs"]
    assert here["trace"] == there["trace"]
    assert here["log"] == there["log"]
    assert len(here["paths"]) == 2, here["paths"]
    built = {row[2].split("-", 1)[1] for row in here["trace"]}
    assert {"parity-ca-dep", "parity-ca-flat", "parity-ca-text", "parity-ca-top", "parity-ca-top-dev"} <= built
    assert any(row[3].startswith("parity-1:") for row in here["trace"]), here["trace"]


async def test_a_floating_output_on_a_nix_2_34_store_is_keyed_by_the_derivations_hash(tmp_path: Path) -> None:
    """`registerOutputs` of Nix 2.34 keys each realisation by `staticOutputHashes` (`derivation-builder.cc:1990`
    of 2.34) and signs `Realisation`'s JSON (`realisation.cc:28` of 2.34)."""
    if NIX_FLOOR_BIN is None:
        pytest.skip("NIX_FLOOR_BIN names no Nix 2.34")
    key = tmp_path / "secret"
    _rc, secret, _err, _both = await run_subproc([NIX_BIN, "key", "generate-secret", "--key-name", "parity-1"])
    key.write_text(secret)
    before = fallthroughs("BuildDerivation")
    # The guest's own daemon is Nix 2.35. A 2.34 daemon that asks it for a realisation fails the build: 2.35
    # cannot read the hash-keyed id (`worker-protocol.cc:491`). That is no part of what this test compares.
    alone = ("--option", "substituters", "")
    here = await _floating(tmp_path, Side.pynixd, key, NIX_FLOOR_BIN, HASH_KEYED_TRACE, alone)
    assert fallthroughs("BuildDerivation") == before, "the daemon built a floating derivation of a Nix 2.34 store"
    there = await _floating(tmp_path, Side.daemon, key, NIX_FLOOR_BIN, HASH_KEYED_TRACE, alone)

    for name in ("paths", "info", "valid", "refs", "trace", "log"):
        assert here[name] == there[name], (name, here[name], there[name])
    assert all(row[0].startswith("sha256:") for row in here["trace"]), here["trace"]
    assert any(row[3].startswith("parity-1:") for row in here["trace"]), here["trace"]


CA_TWIN = (
    'derivation { name = "parity-ca-twin"; system = builtins.currentSystem; builder = "/bin/sh"; '
    '__contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256"; '
    'args = [ "-c" "echo twin > $out" ]; }'
)


async def _held(tmp_path: Path, route: Side) -> tuple[bool, str]:
    """Build `CA_TWIN` while this process holds its final path's lock, as a concurrent build would.

    Whether the build was still running when the lock was let go, and the path it gave.
    """
    content = tmp_path / route.name / "parity-ca-twin"
    content.parent.mkdir(parents=True)
    content.write_text("twin\n")
    _rc, final, _err, _both = await run_subproc(
        [
            NIX_BIN,
            "store",
            "add",
            "--store",
            tmp_path / route.name / "dry",
            "--dry-run",
            "--name",
            "parity-ca-twin",
            content,
        ]
    )
    async with _serve(tmp_path, route, experimental_features=("ca-derivations",)) as (url, root):
        lock = root / "nix/store" / f"{final.strip().rsplit('/', 1)[-1]}.lock"
        lock.parent.mkdir(parents=True, exist_ok=True)
        done = anyio.Event()
        out: list[str] = []

        async def build() -> None:
            _rc, stdout, _err, _both = await run_subproc(
                [
                    NIX_BIN,
                    "build",
                    "--store",
                    url,
                    "--extra-experimental-features",
                    "ca-derivations",
                    "--impure",
                    "--no-link",
                    "--print-out-paths",
                    "--expr",
                    CA_TWIN,
                ]
            )
            out.append(stdout.strip())
            done.set()

        with lock.open("a") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            async with anyio.create_task_group() as group:
                group.start_soon(build)
                await anyio.sleep(5)
                waited = not done.is_set()
                fcntl.flock(held, fcntl.LOCK_UN)
    return waited, out[0]


async def test_a_floating_output_waits_for_the_lock_on_its_path(tmp_path: Path) -> None:
    """`lockPaths(..., wait = !optFixedPath)` (`derivation-builder.cc:1510`): a floating output waits; it does not fail."""
    here = await _held(tmp_path, Side.pynixd)
    there = await _held(tmp_path, Side.daemon)

    assert here == there
    assert here[0], "the build finished while another process held the lock on its path"


IMPURE_ENV = (
    'derivation { name = "parity-impure-env"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'impureEnvVars = [ "PARITY_TOKEN" "PARITY_EXTRA" ]; outputHashMode = "flat"; outputHashAlgo = "sha256"; '
    f'outputHash = "{FAKE_HASH}"; '
    'args = [ "-c" "echo token=$PARITY_TOKEN extra=$PARITY_EXTRA; echo x > $out" ]; }'
)


async def _impure_env(tmp_path: Path, route: Side) -> list[str]:
    async with _serve(tmp_path, route, experimental_features=("configurable-impure-env",)) as (url, _root):
        _rc, _out, err, _both = await run_subproc(
            [
                NIX_BIN,
                "build",
                "--store",
                url,
                "--extra-experimental-features",
                "configurable-impure-env",
                "--option",
                "extra-impure-env",
                "PARITY_TOKEN=lost PARITY_EXTRA=lost",
                "--option",
                "impure-env",
                "PARITY_TOKEN=secret",
                "--impure",
                "--no-link",
                "--print-build-logs",
                "--expr",
                IMPURE_ENV,
            ],
            expected_retcode=1,
        )
    return [line for line in err.splitlines() if line.startswith("parity-")]


async def test_impure_env_reaches_a_fixed_output_build_as_the_daemon_passes_it(tmp_path: Path) -> None:
    """`initEnv` reads `impure-env` before the environment (`derivation-builder.cc:762`)."""
    before = fallthroughs("BuildDerivation")
    here = await _impure_env(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox builds parity-impure-env"
    there = await _impure_env(tmp_path, Side.daemon)

    assert here == there
    assert any(line.endswith("token=secret extra=") for line in here), here


def _all_fallthroughs() -> float:
    return sum(
        sample.value
        for metric in REGISTRY.collect()
        if metric.name == "pynixd_op_fallthrough"
        for sample in metric.samples
        if sample.name == "pynixd_op_fallthrough_total"
    )


async def _synced_writes(tmp_path: Path, route: Side) -> dict[str, Any]:
    """Under `fsync-store-paths`: a dump (`nix store add`), a NAR (`nix copy`), and a fixed output built twice."""
    tree = tmp_path / "tree"
    if not tree.exists():
        (tree / "a" / "b").mkdir(parents=True)
        (tree / "top").write_text("top\n")
        (tree / "a" / "middle").write_text("middle\n")
        (tree / "a" / "b" / "deep").write_text("deep\n")
        (tree / "link").symlink_to("top")
    source = f"local?root={tmp_path / route.name / 'source'}"
    sync = ("--option", "fsync-store-paths", "true")
    async with _serve(tmp_path, route) as (url, root):
        _rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "store", "add", "--store", url, *sync, "--name", "parity-synced-tree", str(tree)]
        )
        added = out.strip()
        (tmp_path / "copied").write_text("copied\n")
        _rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "store", "add-file", "--store", source, str(tmp_path / "copied")]
        )
        copied = out.strip()
        await run_subproc([NIX_BIN, "copy", "--no-check-sigs", *sync, "--from", source, "--to", url, copied])
        _rc, _out, err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, *sync, "--impure", "--no-link", "--expr", FOD_FLAT],
            expected_retcode=1,
        )
        got = next(line.split()[-1] for line in err.splitlines() if line.strip().startswith("got:"))
        _rc, out, _err, _both = await run_subproc(
            [
                NIX_BIN,
                "build",
                "--store",
                url,
                *sync,
                "--impure",
                "--no-link",
                "--print-out-paths",
                "--expr",
                _fod("parity-fod-flat", "flat", "echo flat > $out", got),
            ]
        )
        built = out.strip()
    valid, refs = _rows(root)
    return {
        "paths": {"added": added, "copied": copied, "built": built},
        "errors": _errors(err),
        "valid": valid,
        "refs": refs,
        "real": Path(os.path.realpath(root / "nix" / "store")),
    }


@pytest.mark.parametrize("backend", BACKENDS)
async def test_fsync_store_paths_syncs_each_path_before_pynixd_registers_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, backend: str
) -> None:
    """`recursiveSync` and `syncParent` before `registerValidPath` (`local-store.cc:1136`, `:1298`).

    Nix does not sync a build output (Lillecarl/nix#402); pynixd does. Each write stays in pynixd, its result is
    the daemon's, and every file and directory of each new path is synced, its symlink not. The extension syncs a
    tree in Rust, past `os.fsync`, so with it the tree's `sync_tree` call stands for its files and directories.
    """
    synced: list[str] = []
    fsync = os.fsync

    def record(fd: int) -> None:
        synced.append(os.readlink(f"/proc/self/fd/{fd}"))
        fsync(fd)

    monkeypatch.setattr(os, "fsync", record)
    if backend == "python":
        monkeypatch.setattr(native, "module", None)
    else:
        found = native.module
        assert found is not None, "the extension is not built"
        built = found

        class Recorder:
            def __getattr__(self, name: str) -> object:
                return getattr(built, name)

            def sync_tree(self, path: Path, threads: int) -> tuple[int, int]:
                counts: tuple[int, int] = built.sync_tree(path, threads)
                synced.append(os.path.realpath(path))
                return counts

        monkeypatch.setattr(native, "module", Recorder())
    before = _all_fallthroughs()
    here = await _synced_writes(tmp_path, Side.pynixd)
    assert _all_fallthroughs() == before, "the daemon took a write of the pynixd route"
    real = here["real"]
    # `os.fsync` is the process's: another task's sync between two of this store's breaks the order (#1861).
    mine = [path for path in synced if path == str(real) or path.startswith(f"{real}/")]
    there = await _synced_writes(tmp_path, Side.daemon)

    for key in ("paths", "errors", "valid", "refs"):
        assert here[key] == there[key], (key, here[key], there[key])
    tree = str(real / here["paths"]["added"].rsplit("/", 1)[-1])
    if backend == "python":
        expected = [f"{tree}/top", f"{tree}/a/middle", f"{tree}/a/b/deep", f"{tree}/a/b", f"{tree}/a", tree, str(real)]
    else:
        expected = [tree, str(real)]
    assert [path for path in mine if path.startswith(tree) or path == str(real)][: len(expected)] == expected, mine
    assert f"{tree}/link" not in mine, mine
    for key in ("copied", "built"):
        path = str(real / here["paths"][key].rsplit("/", 1)[-1])
        assert path in mine, (f"pynixd did not sync the {key} path", mine)
        assert mine[mine.index(path) + 1] == str(real), (key, mine)


async def _registrations(tmp_path: Path, sync: bool) -> list[str]:
    """An add and a build on the pynixd route; the paths it registered, in order."""
    settings = {"sync_before_registering": True} if sync else {}
    async with _serve(tmp_path / str(sync), Side.pynixd, settings=settings) as (url, _root):
        (tmp_path / "registered").write_text("registered\n")
        _rc, out, _err, _both = await run_subproc(
            [NIX_BIN, "store", "add-file", "--store", url, str(tmp_path / "registered")]
        )
        _rc, built, _err, _both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths", "--expr", DEP]
        )
    return [out.strip(), built.strip()]


async def test_sync_before_registering_syncs_before_each_registration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`registerValidPaths` calls `sync()` first with `sync-before-registering` (`local-store.cc:964`)."""
    syncs: list[None] = []
    sync = os.sync

    def record() -> None:
        syncs.append(None)
        sync()

    monkeypatch.setattr(os, "sync", record)
    before = _all_fallthroughs()
    off = await _registrations(tmp_path, sync=False)
    assert syncs == [], "pynixd synced with sync-before-registering off"
    on = await _registrations(tmp_path, sync=True)
    assert _all_fallthroughs() == before, "the daemon took a write of the pynixd route"
    assert on == off
    # The added file, the derivation, and the build's output: one registration each.
    assert len(syncs) >= 3, syncs


async def test_fsync_metadata_sets_the_databases_synchronous_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`pragma synchronous` is `normal`, or `off` without `fsync-metadata` (`local-store.cc:536`)."""
    opened: list[LocalStoreDB] = []
    original = LocalStoreDB.open

    async def capture(*args: Any, **kwargs: Any) -> LocalStoreDB:
        db = await original(*args, **kwargs)
        opened.append(db)
        return db

    monkeypatch.setattr(LocalStoreDB, "open", capture)
    modes = {}
    for fsync_metadata in (True, False):
        opened.clear()
        settings = {"fsync_metadata": fsync_metadata}
        root = tmp_path / str(fsync_metadata)
        # The pragma is SQLite's: PostgreSQL has none, and the server's `synchronous_commit` stands.
        async with _serve(root, Side.pynixd, settings=settings, postgres=None) as (url, _root):
            (root / "added").write_text("added\n")
            await run_subproc([NIX_BIN, "store", "add-file", "--store", url, str(root / "added")])
            async with opened[-1].backend.transaction("which mode") as session:
                row = await session.fetchone("PRAGMA synchronous")
        modes[fsync_metadata] = row[0] if row else None
    assert modes == {True: 1, False: 0}, modes


async def _flat_with_references(tmp_path: Path, route: Side) -> tuple[int, list[str]]:
    async with _serve(tmp_path, route) as (url, _root):
        rc, _out, err, _both = await run_subproc(
            [
                NIX_BIN,
                "build",
                "--store",
                url,
                "--impure",
                "--no-link",
                "--expr",
                _fod("parity-fod-flat-dep", "flat", "echo ${dep} > $out"),
            ],
            expected_retcode=None,
        )
    return rc, _errors(err)


async def test_a_flat_fixed_output_with_a_reference_fails_as_the_daemon_fails_it(tmp_path: Path) -> None:
    """`makeFixedOutputPath` (`store-dir-config.cc:119`) refuses a flat address with references."""
    before = fallthroughs("BuildDerivation")
    here = await _flat_with_references(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before
    there = await _flat_with_references(tmp_path, Side.daemon)
    assert here == there


# `out` refers to `dev` and to itself. The scratch path is random, so the log holds no output path.
IMPURE = (
    'derivation { name = "parity-impure"; system = builtins.currentSystem; builder = "/bin/sh"; '
    '__impure = true; outputHashMode = "recursive"; outputHashAlgo = "sha256"; outputs = [ "out" "dev" ]; '
    'impureEnvVars = [ "PARITY_TOKEN" ]; '
    'args = [ "-c" "echo token=$PARITY_TOKEN checked=$NIX_OUTPUT_CHECKED; echo dev > $dev; echo $dev $out > $out" ]; }'
)
IMPURE_FEATURES = ("ca-derivations", "impure-derivations", "configurable-impure-env")


async def _impure_rebuilt(tmp_path: Path, route: Side) -> dict[str, Any]:
    """An impure derivation built, checked and repaired: each step's exit, lines, store and rows."""
    seen: dict[str, Any] = {}
    async with _serve(tmp_path, route, experimental_features=IMPURE_FEATURES) as (url, root):
        store = root / "nix" / "store"
        for step, args in (("built", ()), ("checked", ("--rebuild",)), ("repaired", ("--repair",))):
            rc, out, err, _both = await run_subproc(
                [
                    NIX_BIN,
                    "build",
                    "--store",
                    url,
                    "--extra-experimental-features",
                    " ".join(IMPURE_FEATURES),
                    "--impure",
                    "--no-link",
                    "--print-out-paths",
                    *args,
                    "--expr",
                    IMPURE,
                ],
                expected_retcode=None,
            )
            seen[step] = {
                "rc": rc,
                "out": len(out.split()),
                "stderr": err.splitlines(),
                "store": sorted(p.name for p in store.iterdir() if not p.name.endswith((".drv", ".lock"))),
                "rows": len(_rows(root)[0]),
            }
    return seen


async def test_a_check_or_repair_of_an_impure_derivation_builds_it_again(tmp_path: Path) -> None:
    """`derivation-goal.cc:71`: an impure derivation has no valid output, so a check or a repair builds it.

    A check then fails in `assertPathValidity` (`:417`), as the daemon's does. The daemon's repair fails to move
    the old output into itself (Lillecarl/nix#404); pynixd's replaces it.
    """
    before = fallthroughs("BuildDerivation")
    here = await _impure_rebuilt(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "the daemon built a check or a repair of the pynixd route"
    there = await _impure_rebuilt(tmp_path, Side.daemon)

    assert here["built"] == there["built"]
    mine, theirs = dict(here["checked"]), dict(there["checked"])
    # The daemon's `BuildDerivation` answers with its own `error: ` prefix, and pynixd removes it
    # (`scheduler.without_error_prefix`), so both print the line once. nixidae/nixidae#1204.
    assert mine.pop("stderr")[-1] == "error: some outputs are unexpectedly invalid", here["checked"]
    assert theirs.pop("stderr")[-1] == "error: some outputs are unexpectedly invalid", there["checked"]
    assert mine == theirs
    assert there["repaired"]["rc"] == 1
    assert any(
        line.startswith("error: renaming ") and line.endswith("Not a directory") for line in there["repaired"]["stderr"]
    ), there["repaired"]
    assert here["repaired"]["rc"] == 0, here["repaired"]
    assert (here["repaired"]["store"], here["repaired"]["rows"]) == (there["built"]["store"], there["built"]["rows"])


async def _impure(tmp_path: Path, route: Side) -> dict[str, Any]:
    async with _serve(tmp_path, route, experimental_features=IMPURE_FEATURES) as (url, root):
        _rc, out, err, _both = await run_subproc(
            [
                NIX_BIN,
                "build",
                "--store",
                url,
                "--extra-experimental-features",
                " ".join(IMPURE_FEATURES),
                "--option",
                "impure-env",
                "PARITY_TOKEN=secret",
                "--impure",
                "--no-link",
                "--print-out-paths",
                "--print-build-logs",
                "--expr",
                IMPURE,
            ]
        )
        paths = out.split()
        _rc, info, _err, _both = await run_subproc([NIX_BIN, "path-info", "--store", url, "--json", *paths])
        contents = {path: (root / path.lstrip("/")).read_text() for path in paths}
    trace = store_rows(
        root / "nix/var/nix/db/db.sqlite",
        "SELECT drvPath, outputName, outputPath FROM BuildTraceV3 ORDER BY drvPath, outputName",
    )
    valid, refs = _rows(root)
    return {
        "paths": paths,
        "info": _without_times(json.loads(info)),
        "contents": contents,
        "valid": valid,
        "refs": refs,
        "trace": trace,
        "log": [line for line in err.splitlines() if line.startswith("parity-")],
    }


async def test_an_impure_derivation_builds_where_the_daemon_builds_it(tmp_path: Path) -> None:
    """`registerOutputs` addresses an impure output as a floating one (`derivation-builder.cc:1469`) and registers
    no realisation (`:1667`); `initEnv` passes `impureEnvVars` and no `NIX_OUTPUT_CHECKED` (`:749`, `:761`)."""
    before = fallthroughs("BuildDerivation")
    here = await _impure(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox builds parity-impure"
    there = await _impure(tmp_path, Side.daemon)

    assert here == there
    assert len(here["paths"]) == 2, here["paths"]
    assert here["trace"] == []
    assert any(line.endswith("token=secret checked=") for line in here["log"]), here["log"]


def _export_drv(name: str, dep: str) -> str:
    return (
        f"let dep = {dep}; in "
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        'exportReferencesGraph = [ "graph" (builtins.unsafeDiscardOutputDependency dep.drvPath) ]; '
        'args = [ "-c" "echo > $out" ]; }'
    )


# A derivation in the graph whose output was never built, and one whose output is floating. The context
# of `drvPath` alone would build every output first.
EXPORT_ERRORS = {
    "invalid": _export_drv("parity-export-invalid", _script("parity-export-unbuilt", "echo > $out")),
    "floating": _export_drv("parity-export-floating", _ca("parity-export-ca", "echo > $out")),
}


async def _export_errors(tmp_path: Path, route: Side) -> dict[str, tuple[int, list[str]]]:
    results: dict[str, tuple[int, list[str]]] = {}
    async with _serve(tmp_path, route, experimental_features=("ca-derivations",)) as (url, _root):
        for name, expr in EXPORT_ERRORS.items():
            rc, _out, err, _both = await run_subproc(
                [
                    NIX_BIN,
                    "build",
                    "--store",
                    url,
                    "--extra-experimental-features",
                    "ca-derivations",
                    "--impure",
                    "--no-link",
                    "--expr",
                    expr,
                ],
                expected_retcode=None,
            )
            results[name] = rc, _errors(err)
    return results


async def test_a_derivation_in_the_export_graph_without_an_output_path_fails_as_the_daemon_fails_it(
    tmp_path: Path,
) -> None:
    """`exportReferences` (`store-api.cc:850`) throws a plain `Error`, which `Store::buildDerivation` answers
    as `MISC_FAILURE` with its text (`entry-points.cc:89`)."""
    before = fallthroughs("BuildDerivation")
    here = await _export_errors(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before
    there = await _export_errors(tmp_path, Side.daemon)

    assert here == there
    assert any("is not valid" in line for line in here["invalid"][1]), here
    assert any("exportReferences on CA derivations" in line for line in here["floating"][1]), here


# A floating Git output, one that refers to itself, and a fixed one with the wrong hash.
GIT_OUTPUTS = {
    "floating": _ca("parity-git", "echo git > $out", "git"),
    "self": _ca("parity-git-self", "echo $out > $out", "git"),
    "fixed": _fod("parity-git-fod", "git", "echo fod > $out"),
}
GIT_FEATURES = ("ca-derivations", "git-hashing")


async def _git_outputs(tmp_path: Path, route: Side) -> dict[str, Any]:
    results: dict[str, Any] = {}
    async with _serve(tmp_path, route, experimental_features=GIT_FEATURES) as (url, root):
        for name, expr in GIT_OUTPUTS.items():
            rc, out, err, _both = await run_subproc(
                [
                    NIX_BIN,
                    "build",
                    "--store",
                    url,
                    "--extra-experimental-features",
                    " ".join(GIT_FEATURES),
                    "--impure",
                    "--no-link",
                    "--print-out-paths",
                    "--expr",
                    expr,
                ],
                expected_retcode=None,
            )
            results[name] = rc, out.split(), _errors(err) if rc else []
    results["valid"], results["refs"] = _rows(root)
    return results


async def test_a_git_hashed_output_lands_where_the_daemon_puts_it(tmp_path: Path) -> None:
    """`newInfoFromCA` hashes a Git output with `git::dumpHash`, no modulo (`derivation-builder.cc:1366`), and
    `makeFixedOutputPath` refuses its references (`store-dir-config.cc:119`)."""
    before = fallthroughs("BuildDerivation")
    here = await _git_outputs(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox builds each Git-hashed derivation"
    there = await _git_outputs(tmp_path, Side.daemon)

    assert here == there
    assert here["floating"][0] == 0, here
    assert any("not allowed to refer to other store paths" in line for line in here["self"][2]), here
    assert any("hash mismatch" in line for line in here["fixed"][2]), here


FETCHED = b"fetched by builtin:fetchurl\n"


def _sri(data: bytes) -> str:
    return "sha256-" + base64.b64encode(hashlib.sha256(data).digest()).decode()


def _nar_string(data: bytes) -> bytes:
    return len(data).to_bytes(8, "little") + data + b"\0" * (-len(data) % 8)


# `executable` makes the output recursive: its hash is that of the file's NAR.
EXECUTABLE_NAR = (
    b"".join(_nar_string(s) for s in (b"nix-archive-1", b"(", b"type", b"regular", b"executable", b"", b"contents"))
    + _nar_string(FETCHED)
    + _nar_string(b")")
)


@contextlib.asynccontextmanager
async def _http(tmp_path: Path) -> AsyncIterator[tuple[str, dict[str, Any]]]:
    """The files the fetches ask for, at the address the server binds.

    Not `localhost`: curl tries `::1` first, and another test's server can hold the same port number there. A
    pynixd cache did once and answered 401 (nixidae/nixidae#1321).

    *seen* records the path and User-Agent of each request. `/bucket/held` sets `seen["arrived"]` and answers
    once `seen["release"]` is set.
    """
    tree = tmp_path / "tree"
    (tree / "sub").mkdir(parents=True)
    (tree / "sub" / "file").write_text("unpacked\n")
    (tree / "run").write_text("#!/bin/sh\n")
    (tree / "run").chmod(0o755)
    nar = b"".join(dump_path(tree))
    seen: dict[str, Any] = {"requests": [], "nar": nar, "arrived": anyio.Event(), "release": anyio.Event()}
    mirrored = f"/mirror/sha256/{hashlib.sha256(FETCHED).hexdigest()}"

    async def handle(request: web.Request) -> web.StreamResponse:
        authorization = request.headers.get("Authorization", "")
        # A SigV4 signature covers the time of the request.
        authorization = _SIGV4_DATE.sub("/DATE/", _SIGV4_SIGNATURE.sub("Signature=SIG", authorization))
        seen["requests"].append(
            (
                request.path,
                request.headers.get("User-Agent", ""),
                authorization,
                request.headers.get("x-amz-security-token", ""),
            )
        )
        if request.path == "/bucket/held":
            seen["arrived"].set()
            await seen["release"].wait()
        if request.path in ("/file", "/bucket/file", "/bucket/held", mirrored):
            return web.Response(body=FETCHED)
        if request.path == "/tree.nar":
            return web.Response(body=nar)
        if request.path == "/forbidden":
            return web.Response(status=403, text="go away\n")
        return web.Response(status=404, text="no such file\n")

    app = web.Application()
    app.router.add_route("GET", "/{tail:.*}", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    try:
        yield f"http://127.0.0.1:{runner.addresses[0][1]}", seen
    finally:
        await runner.cleanup()


_ELAPSED = re.compile(r"after \d+ ms")
_SIGV4_DATE = re.compile(r"/\d{8}/")
_SIGV4_SIGNATURE = re.compile(r"Signature=[0-9a-f]+")


def _fetchurl(name: str, url: str, extra: str) -> str:
    return f'import <nix/fetchurl.nix> {{ name = "{name}"; url = "{url}"; {extra} }}'


def _tree(path: Path) -> list[str] | str:
    if path.is_dir():
        return sorted(f"{p.relative_to(path)} {oct(p.lstat().st_mode)}" for p in path.rglob("*"))
    return f"{path.read_text()} {oct(path.lstat().st_mode)}"


async def _fetches(tmp_path: Path, route: Side, base: str, seen: dict[str, Any]) -> dict[str, Any]:
    results: dict[str, Any] = {}
    secret = base.replace("http://", "http://user:secret@")
    s3 = f"endpoint={base}&region=eu-north-1"
    async with _serve(tmp_path, route) as (url, root):
        fetches = {
            "flat": ((), _fetchurl("parity-fetch", f"{base}/file", f'hash = "{_sri(FETCHED)}";')),
            "executable": (
                (),
                _fetchurl("parity-fetch-exe", f"{base}/file", f'hash = "{_sri(EXECUTABLE_NAR)}"; executable = true;'),
            ),
            "unpack": (
                (),
                _fetchurl("parity-fetch-nar", f"{base}/tree.nar", f'hash = "{_sri(seen["nar"])}"; unpack = true;'),
            ),
            "mirror": (
                ("--option", "hashed-mirrors", f"{base}/mirror"),
                _fetchurl("parity-fetch-mirror", f"{base}/gone", f'hash = "{_sri(FETCHED)}";'),
            ),
            "missing": ((), _fetchurl("parity-fetch-missing", f"{base}/gone", f'hash = "{FAKE_HASH}";')),
            "forbidden": ((), _fetchurl("parity-fetch-forbidden", f"{base}/forbidden", f'hash = "{FAKE_HASH}";')),
            "wrong-hash": ((), _fetchurl("parity-fetch-wrong", f"{base}/file", f'hash = "{FAKE_HASH}";')),
            # curl takes the scheme; nothing listens on port 1.
            "ftp-refused": (
                ("--option", "download-attempts", "1"),
                _fetchurl("parity-fetch-ftp", "ftp://localhost:1/file", f'hash = "{FAKE_HASH}";'),
            ),
            # `displayUri` (`filetransfer.cc:1280`) keeps the password out of every message.
            "credentials": ((), _fetchurl("parity-fetch-creds", f"{secret}/file", f'hash = "{_sri(FETCHED)}";')),
            "credentials-missing": (
                (),
                _fetchurl("parity-fetch-creds-missing", f"{secret}/gone", f'hash = "{FAKE_HASH}";'),
            ),
            # `setupForS3` (`filetransfer.cc:1294`): HTTP to the endpoint, signed with the environment's credentials.
            "s3": ((), _fetchurl("parity-fetch-s3", f"s3://bucket/file?{s3}", f'hash = "{_sri(FETCHED)}";')),
            "s3-missing": (
                (),
                _fetchurl("parity-fetch-s3-missing", f"s3://bucket/gone?{s3}", f'hash = "{FAKE_HASH}";'),
            ),
            "s3-no-key": ((), _fetchurl("parity-fetch-s3-no-key", f"s3://bucket?{s3}", f'hash = "{FAKE_HASH}";')),
        }
        for name, (options, expr) in fetches.items():
            seen["requests"].clear()
            rc, out, err, _both = await run_subproc(
                [
                    NIX_BIN,
                    "build",
                    "--store",
                    url,
                    *options,
                    "--impure",
                    "--no-link",
                    "--print-out-paths",
                    "--expr",
                    expr,
                ],
                expected_retcode=None,
            )
            paths = out.split()
            # curl's error buffer names the time a refused connect took, which differs from run to run.
            errors = [_ELAPSED.sub("after N ms", line) for line in _errors(err)] if rc else []
            results[name] = rc, paths, [_tree(root / p.lstrip("/")) for p in paths], errors, list(seen["requests"])
    results["valid"], results["refs"] = _rows(root)
    return results


def _aws_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Both daemons resolve S3 credentials from their environment (`derivation-builder.cc:622`), and only there."""
    for name, value in {
        "AWS_ACCESS_KEY_ID": "AKIDPARITY",
        "AWS_SECRET_ACCESS_KEY": "parity-secret",
        "AWS_SESSION_TOKEN": "parity-token",
        "AWS_CONFIG_FILE": str(tmp_path / "aws-config"),
        "AWS_SHARED_CREDENTIALS_FILE": str(tmp_path / "aws-credentials"),
        "AWS_EC2_METADATA_DISABLED": "true",
    }.items():
        monkeypatch.setenv(name, value)


def _epoll_waits(pid: int) -> list[int]:
    """The threads of *pid* that wait in `epoll_wait`."""
    waiting = []
    for task in Path(f"/proc/{pid}/task").glob("*"):
        with contextlib.suppress(OSError):  # the thread or the process ended since the listing
            if (task / "wchan").read_text().strip() == "do_epoll_wait":
                waiting.append(int(task.name))
    return waiting


def _command(pid: int) -> bytes:
    """The command line of *pid*, empty once it has ended."""
    try:
        return Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return b""


async def test_the_daemon_forks_an_s3_fetch_from_a_worker_with_no_aws_threads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`preResolveAwsCredentials` (`derivation-builder.cc:622`) runs the AWS credential chain in the daemon's
    worker, and the chain's event-loop threads outlive it. The worker then forks the builder, which can wait
    forever on a mutex one of them held (Lillecarl/nix#424, nixidae/nixidae#1283). The guests' Nix runs the
    chain in a process of its own (`nix/nix-aws-credentials-in-a-child.patch`). Unpatched, the worker holds
    8 threads in `epoll_wait` while its builder fetches."""
    _aws_environment(tmp_path, monkeypatch)
    async with _http(tmp_path) as (base, seen), _serve(tmp_path, Side.daemon) as (url, root):
        expr = _fetchurl(
            "parity-fetch-s3-held",
            f"s3://bucket/held?endpoint={base}&region=eu-north-1",
            f'hash = "{_sri(FETCHED)}";',
        )
        rc: list[int] = []

        async def build() -> None:
            command = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", expr]
            rc.append((await run_subproc(command, expected_retcode=None))[0])

        async with anyio.create_task_group() as tg:
            tg.start_soon(build)
            with anyio.fail_after(60):
                await seen["arrived"].wait()
            ours = set(descendants(os.getpid())) - lane_processes()
            # A zygote of another store waits in epoll (`builder/zygote.py`).
            ours = {pid for pid in ours if b"pynixd_store.builder.zygote" not in _command(pid)}
            # The worker and its builder, below this store's daemon: without them the scan saw nothing it guards.
            # Only they are scanned: another test's processes in this xdist worker wait in epoll too
            # (nixidae/nixidae#2214).
            workers = {worker for pid in ours if str(root).encode() in _command(pid) for worker in descendants(pid)}
            watched = workers & ours
            waiting = {pid: (threads, _command(pid)) for pid in sorted(watched) if (threads := _epoll_waits(pid))}
            seen["release"].set()
    assert waiting == {}, waiting
    assert watched, "the scan saw no worker of the daemon"
    assert rc == [0], rc


async def test_builtin_fetchurl_fetches_what_the_daemon_fetches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`builtinFetchurl` (`builtins/fetchurl.cc:10`): a flat file, an executable one, an unpacked NAR, the
    hashed mirrors first, an S3 object, and the errors of a missing file, a refused one and a wrong hash."""
    _aws_environment(tmp_path, monkeypatch)
    # One server for both runs: the URL is part of the derivation, so its port must not change.
    async with _http(tmp_path) as (base, seen):
        before = fallthroughs("BuildDerivation")
        here = await _fetches(tmp_path, Side.pynixd, base, seen)
        assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox runs every builtin:fetchurl"
        there = await _fetches(tmp_path, Side.daemon, base, seen)

    assert here == there
    assert here["flat"][0] == here["executable"][0] == here["unpack"][0] == here["mirror"][0] == 0, here
    assert here["mirror"][4][0][0].startswith("/mirror/sha256/"), here["mirror"]
    assert any("HTTP error" in line and "404" in line for line in here["missing"][3]), here["missing"]
    assert here["flat"][4][0][1].startswith("curl/"), here["flat"]
    assert any("Could not connect to server (7)" in line for line in here["ftp-refused"][3]), here["ftp-refused"]
    assert here["credentials"][0] == 0, here["credentials"]
    assert here["credentials"][4][0][2].startswith("Basic "), here["credentials"]
    missing = here["credentials-missing"][3]
    assert any("HTTP error" in line for line in missing), missing
    assert not any("secret" in line for line in missing), missing
    assert here["s3"][0] == 0, here["s3"]
    path, _agent, authorization, token = here["s3"][4][0]
    assert path == "/bucket/file", here["s3"]
    assert authorization.startswith("AWS4-HMAC-SHA256 Credential=AKIDPARITY/DATE/eu-north-1/s3/aws4_request"), here[
        "s3"
    ]
    assert token == "parity-token", here["s3"]
    assert any(f"{base}/bucket/gone" in line for line in here["s3-missing"][3]), here["s3-missing"]
    assert any("URI has a missing or invalid key" in line for line in here["s3-no-key"][3]), here["s3-no-key"]


#: Package trees for `builtin:buildenv`; "->" makes a symbolic link.
PROFILE_PACKAGES = {
    "env-a": {
        "bin/a": "a",
        "bin/same": "a",
        "share/doc/a": "a",
        "lib": "->bin",
        ".hidden": "",
        "manifest.json": "",
        "gone": "->/nowhere",
    },
    "env-b": {"bin/b": "b", "bin/same": "b", "share/doc/b": "b"},
    "env-c": {"bin/c": "c"},
    "conflict-a": {"bin/x": "a"},
    "conflict-b": {"bin/x": "b"},
    "file-a": {"etc": "a"},
    "dir-b": {"etc/x": "b"},
    "merge-a": {"share/x": "a"},
    "merge-b": {"share/y": "b"},
    "merge-c": {"share": "c"},
}

#: Each profile: (active, priority, package); `env-c` is in `env-a`'s propagated-user-env-packages.
PROFILES = {
    "profile": [("true", 3, "env-a"), ("true", 5, "env-b"), ("false", 1, "env-c"), ("true", 5, "file")],
    "conflict": [("true", 5, "conflict-a"), ("true", 5, "conflict-b")],
    "non-directory": [("true", 1, "file-a"), ("true", 2, "dir-b")],
    "directory": [("true", 1, "merge-a"), ("true", 2, "merge-b"), ("true", 3, "merge-c")],
}


def _packages(root: Path, names: Iterable[str]) -> None:
    for name in names:
        for rel, text in PROFILE_PACKAGES[name].items():
            path = root / name / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            if text.startswith("->"):
                path.symlink_to(text[2:])
            else:
                path.write_text(text)


def _profile(packages: Path, name: str) -> str:
    entries = " ".join(
        f'[ "{active}" {priority} 1 '
        + (
            '(builtins.toFile "file" "f")'
            if pkg == "file"
            else f'(builtins.path {{ path = {packages}/{pkg}; name = "{pkg}"; }})'
        )
        + " ]"
        for active, priority, pkg in PROFILES[name]
    )
    return (
        f'derivation {{ name = "parity-{name}"; system = "builtin"; builder = "builtin:buildenv"; '
        f'manifest = builtins.toFile "manifest.nix" "[ ]"; derivations = [ {entries} ]; }}'
    )


def _links(path: Path) -> dict[str, str]:
    return {
        str(p.relative_to(path)): os.readlink(p) if p.is_symlink() else oct(p.lstat().st_mode)
        for p in sorted(path.rglob("*"))
    }


async def _profiles(tmp_path: Path, route: Side) -> dict[str, Any]:
    results: dict[str, Any] = {}
    packages = tmp_path / route.name / "packages"
    async with _serve(tmp_path, route) as (url, root):
        _packages(packages, ["env-c"])
        _rc, propagated, _err, _both = await run_subproc(
            [
                NIX_BIN,
                "eval",
                "--store",
                url,
                "--impure",
                "--raw",
                "--expr",
                f'builtins.path {{ path = {packages}/env-c; name = "env-c"; }}',
            ]
        )
        _packages(packages, PROFILE_PACKAGES.keys() - {"env-c"})
        (packages / "env-a" / "nix-support").mkdir()
        (packages / "env-a" / "nix-support" / "propagated-user-env-packages").write_text(f"{propagated}\n")
        for name in PROFILES:
            rc, out, err, _both = await run_subproc(
                [
                    NIX_BIN,
                    "build",
                    "--store",
                    url,
                    "--impure",
                    "--no-link",
                    "--print-out-paths",
                    "--expr",
                    _profile(packages, name),
                ],
                expected_retcode=None,
            )
            paths = out.split()
            results[name] = rc, paths, [_links(root / p.lstrip("/")) for p in paths], err.splitlines()
    results["valid"], results["refs"] = _rows(root)
    return results


async def test_builtin_buildenv_builds_the_profile_the_daemon_builds(tmp_path: Path) -> None:
    """`builtinBuildenv` (`builtins/buildenv.cc:173`): merged directories, priorities, a propagated package,
    the skipped names, its two warnings, and the errors of a conflict and of both collisions."""
    before = fallthroughs("BuildDerivation")
    here = await _profiles(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox runs every builtin:buildenv"
    there = await _profiles(tmp_path, Side.daemon)

    assert here == there
    assert here["profile"][0] == 0, here["profile"]
    assert {"bin/c", "share/doc/b", "manifest.nix"} <= set(here["profile"][2][0]), here["profile"]
    assert any("skipping dangling symlink" in line for line in here["profile"][3]), here["profile"]
    assert all(here[name][0] == 1 for name in ("conflict", "non-directory", "directory")), here


def _tar_member(
    tar: tarfile.TarFile, name: str, kind: bytes, *, mode: int = 0o644, data: bytes = b"", link: str = ""
) -> None:
    info = tarfile.TarInfo(name)
    info.type, info.mode, info.size, info.linkname, info.mtime = kind, mode, len(data), link, 1234567890
    tar.addfile(info, io.BytesIO(data) if data else None)


def _tarballs(root: Path) -> None:
    root.mkdir(parents=True)
    with tarfile.open(root / "channel.tar.xz", "w:xz") as tar:
        _tar_member(tar, "nixexprs-1/", tarfile.DIRTYPE, mode=0o755)
        _tar_member(tar, "nixexprs-1/default.nix", tarfile.REGTYPE, data=b"{ }: 1\n")
        _tar_member(tar, "nixexprs-1/closed/", tarfile.DIRTYPE, mode=0o200)
        _tar_member(tar, "nixexprs-1/closed/f", tarfile.REGTYPE, data=b"inside\n")
        _tar_member(tar, "nixexprs-1/run", tarfile.REGTYPE, mode=0o755, data=b"#!/bin/sh\n")
        _tar_member(tar, "nixexprs-1/again", tarfile.LNKTYPE, link="nixexprs-1/default.nix")
        _tar_member(tar, "nixexprs-1/link", tarfile.SYMTYPE, link="default.nix")
    with zipfile.ZipFile(root / "channel.zip", "w") as archive:
        archive.writestr("zipped/default.nix", "{ }: 2\n")
    with tarfile.open(root / "empty.tar", "w"):
        pass
    with tarfile.open(root / "two.tar.gz", "w:gz") as tar:
        _tar_member(tar, "one", tarfile.REGTYPE, data=b"1\n")
        _tar_member(tar, "two", tarfile.REGTYPE, data=b"2\n")
    (root / "garbage.tar").write_bytes(b"this is not an archive\n" * 64)


#: Each case: (channelName, tarball).
CHANNELS = {
    "tar-xz": ("nixpkgs", "channel.tar.xz"),
    "zip": ("other", "channel.zip"),
    "empty": ("empty", "empty.tar"),
    "two": ("two", "two.tar.gz"),
    "garbage": ("garbage", "garbage.tar"),
    "separator": ("a/b", "channel.tar.xz"),
}


def _channel(tarballs: Path, case: str) -> str:
    name, tarball = CHANNELS[case]
    return (
        f'derivation {{ name = "parity-channel-{case}"; system = "builtin"; builder = "builtin:unpack-channel"; '
        f'channelName = "{name}"; src = builtins.path {{ path = {tarballs}/{tarball}; name = "{tarball}"; }}; }}'
    )


async def _channels(tmp_path: Path, route: Side) -> dict[str, Any]:
    results: dict[str, Any] = {}
    # One set for both routes: gzip and zip write the time of writing, and the tarball is an input.
    tarballs = tmp_path / "tarballs"
    if not tarballs.exists():
        _tarballs(tarballs)
    async with _serve(tmp_path, route) as (url, root):
        for case in CHANNELS:
            rc, out, err, _both = await run_subproc(
                [
                    NIX_BIN,
                    "build",
                    "--store",
                    url,
                    "--impure",
                    "--no-link",
                    "--print-out-paths",
                    "--expr",
                    _channel(tarballs, case),
                ],
                expected_retcode=None,
            )
            paths = out.split()
            results[case] = rc, paths, [_links(root / p.lstrip("/")) for p in paths], err.splitlines()
    results["valid"], results["refs"] = _rows(root)
    return results


async def test_builtin_unpack_channel_unpacks_what_the_daemon_unpacks(tmp_path: Path) -> None:
    """`builtinUnpackChannel` (`builtins/unpack-channel.cc:6`) over `unpackTarfile` (`tarfile.cc:202`): a tar.xz
    with a closed directory, a hard link and a symbolic link, a zip, and the errors of an empty tarball, one of
    two files, one that is no archive, and a channel name with a separator."""
    before = fallthroughs("BuildDerivation")
    here = await _channels(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox runs every builtin:unpack-channel"
    there = await _channels(tmp_path, Side.daemon)

    assert here == there
    assert here["tar-xz"][0] == here["zip"][0] == 0, here
    assert {"nixpkgs/closed/f", "nixpkgs/again", "nixpkgs/link"} <= set(here["tar-xz"][2][0]), here["tar-xz"]
    assert all(here[case][0] == 1 for case in ("empty", "two", "garbage", "separator")), here


REBUILDS = {
    "same": (True, _script("parity-check-same", "echo same > $out")),
    # The sandbox has no `date` and no `mkdir`; a read of the kernel's UUID needs no binary.
    "differs": (True, _script("parity-check-differs", "read u < /proc/sys/kernel/random/uuid; echo $u > $out")),
    "never-built": (False, _script("parity-check-never", "echo never > $out")),
    # An opaque path: `makeGoal` substitutes it without repair (`worker.cc:138`).
    "opaque": (False, 'builtins.toFile "parity-check-opaque" "opaque"'),
}


def _sent(op: str) -> float:
    return sum(
        sample.value
        for metric in REGISTRY.collect()
        if metric.name == "pynixd_upstream_ops"
        for sample in metric.samples
        if sample.name == "pynixd_upstream_ops_total" and sample.labels.get("op") == op
    )


async def _rebuilds(tmp_path: Path, route: Side) -> dict[str, Any]:
    results: dict[str, Any] = {}
    async with _serve(tmp_path, route) as (url, root):
        common = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"]
        for name, (first, expr) in REBUILDS.items():
            if first:
                await run_subproc([*common, "--expr", expr])
            rc, out, err, _both = await run_subproc(
                [*common, "--rebuild", "--print-build-logs", "--expr", expr], expected_retcode=None
            )
            results[name] = rc, out.split(), err.replace(str(root), "<root>").splitlines()
    valid, results["refs"] = _rows(root)
    # Each build of `differs` has its own NAR hash.
    results["valid"] = [row[:1] + row[2:] if row[0].endswith("-parity-check-differs") else row for row in valid]
    return results


async def test_a_rebuild_checks_what_the_daemon_checks(tmp_path: Path) -> None:
    """`nix build --rebuild` sends `BuildMode.CHECK`: the same output, a different one, and none built before.

    `registerOutputs` (`derivation-builder.cc:1546`) and `DerivationGoal` (`derivation-goal.cc:143`).
    """
    before = _sent("BuildPathsWithResults"), _sent("BuildDerivation"), fallthroughs("BuildDerivation")
    here = await _rebuilds(tmp_path, Side.pynixd)
    assert (_sent("BuildPathsWithResults"), _sent("BuildDerivation"), fallthroughs("BuildDerivation")) == before, (
        "pynixd's sandbox checks every rebuild"
    )
    there = await _rebuilds(tmp_path, Side.daemon)

    assert here == there
    assert here["same"][0] == 0, here["same"]
    assert here["differs"][0] == 1, here["differs"]
    assert any("may not be deterministic" in line for line in here["differs"][2]), here["differs"]
    assert any("checking is not possible" in line for line in here["never-built"][2]), here["never-built"]
    assert here["opaque"][0] == 0, here["opaque"]


KEPT = "note: keeping build directory "
KEEPS = {
    "fails": _script("parity-keep-fails", "echo left > $NIX_BUILD_TOP/left; exit 1"),
    "differs": _script(
        "parity-keep-differs", "echo left > $NIX_BUILD_TOP/left; read u < /proc/sys/kernel/random/uuid; echo $u > $out"
    ),
    "builds": _script("parity-keep-builds", "echo left > $NIX_BUILD_TOP/left; echo built > $out"),
}


async def _keeps(tmp_path: Path, route: Side) -> dict[str, Any]:
    """Each case under `--keep-failed`: its exit, its lines with the kept directory named `<kept>`, what it kept."""
    results: dict[str, Any] = {}
    async with _serve(tmp_path, route) as (url, root):
        common = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--keep-failed"]
        for name, expr in KEEPS.items():
            extra = []
            if name == "differs":
                await run_subproc([*common, "--expr", expr])
                extra = ["--rebuild"]
            rc, _out, err, _both = await run_subproc([*common, *extra, "--expr", expr], expected_retcode=None)
            kept = [line.removeprefix(KEPT).strip('"') for line in err.splitlines() if line.startswith(KEPT)]
            lines = err.replace(str(root), "<root>")
            found: dict[str, Any] = {}
            for directory in map(Path, kept):
                lines = lines.replace(str(directory).replace(str(root), "<root>"), "<kept>")
                found = {
                    "left": (directory / "left").read_text(),
                    "modes": [oct(p.stat().st_mode & 0o7777) for p in (directory.parent, directory)],
                }
            checks = sorted(p.name.split("-", 1)[1] for p in (root / "nix" / "store").glob("*.check"))
            results[name] = rc, lines.splitlines(), len(kept), found, checks
    return results


async def test_keep_failed_keeps_what_the_daemon_keeps(tmp_path: Path) -> None:
    """`cleanupBuild(false)` (`derivation-builder.cc:1697`): a failed build's directory stays, opened to 0755, and
    a check that differs leaves the rebuilt output at `<path>.check` (`:1553`). A build that succeeds keeps none."""
    before = fallthroughs("BuildDerivation")
    here = await _keeps(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "the daemon built a keep-failed build of the pynixd route"
    there = await _keeps(tmp_path, Side.daemon)

    assert here == there
    assert here["fails"][2:4] == (1, {"left": "left\n", "modes": ["0o755", "0o755"]}), here["fails"]
    assert here["differs"][2] == 1, here["differs"]
    assert here["differs"][4] == ["parity-keep-differs.check"], here["differs"]
    assert any("differs from" in line for line in here["differs"][1]), here["differs"]
    assert (here["builds"][0], here["builds"][2]) == (0, 0), here["builds"]


async def _diff_hooked(tmp_path: Path, route: Side) -> dict[str, Any]:
    record = tmp_path / f"{route.name}-record"
    hook = tmp_path / f"{route.name}-hook"
    hook.write_text(f'#!/bin/sh\necho "$@" > {record}\necho hook says hi\n')
    hook.chmod(0o755)
    async with _serve(tmp_path, route, diff_hook=hook) as (url, root):
        common = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", KEEPS["differs"]]
        await run_subproc(common)
        rc, _out, err, _both = await run_subproc([*common, "--rebuild"], expected_retcode=None)
    checks = sorted(p.name.split("-", 1)[1] for p in (root / "nix" / "store").glob("*.check"))
    return {
        "rc": rc,
        "lines": err.replace(str(hook), "<hook>").replace(str(root), "<root>").splitlines(),
        "checks": checks,
        "ran": record.exists(),
    }


async def test_a_diff_hook_runs_as_the_daemon_runs_it_when_not_root(tmp_path: Path) -> None:
    """`handleDiffHook` (`derivation-builder-impl.cc:34`) without a build user keeps the daemon's ids and groups."""
    before = fallthroughs("BuildDerivation")
    here = await _diff_hooked(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "the daemon checked the pynixd route's build"
    there = await _diff_hooked(tmp_path, Side.daemon)

    assert here == there
    assert (here["rc"], here["checks"], here["ran"]) == (1, ["parity-keep-differs.check"], True), here
    assert "hook says hi" in here["lines"], here


HOOKED = (
    'derivation { name = "parity-hooked"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'outputs = [ "out" "dev" ]; args = [ "-c" "echo out > $out; echo dev > $dev" ]; }'
)
HOOKED_FAILS = _script("parity-hooked-fails", "echo fails > $out")
# Shell builtins only: the hook runs with the daemon's environment. The last line has no line feed.
POST_BUILD_HOOK = """#!/bin/sh
read code < {code}
echo "$#|$DRV_PATH|$OUT_PATHS" >> {record}
printf '%s\\n' "$NIX_CONFIG" > {record}.conf
echo one
echo two >&2
printf tail
exit $code
"""
POST_BUILD_CASES = {"builds": (0, HOOKED, ()), "checks": (0, HOOKED, ("--rebuild",)), "fails": (1, HOOKED_FAILS, ())}


def _activities(err: str) -> list[dict[str, Any]]:
    """The client's `internal-json` events of each post-build-hook activity, and the stop of each build's."""
    events = [json.loads(line.removeprefix("@nix ")) for line in err.splitlines() if line.startswith("@nix ")]
    builds = {e["id"] for e in events if e["action"] == "start" and e["type"] == 105}
    hooks = {e["id"] for e in events if e["action"] == "start" and e["type"] == 110}

    def name(act: int) -> str | int:
        return "build" if act in builds else "hook" if act in hooks else act if act == 0 else "other"

    return [
        {k: name(v) if k in {"id", "parent"} else v for k, v in e.items()}
        for e in events
        if e.get("id") in hooks or (e["action"] == "stop" and e["id"] in builds)
    ]


async def _post_build_hooked(tmp_path: Path, route: Side, *, inherited: bool) -> dict[str, Any]:
    """Each case under a post-build-hook: its exit, its activities, its other lines and what the hook saw.

    With *inherited*, the daemon's environment holds `NIX_CONFIG`.
    """
    here = tmp_path / route.name
    code, record, hook = (
        tmp_path / f"{route.name}-code",
        tmp_path / f"{route.name}-record",
        tmp_path / f"{route.name}-hook",
    )
    hook.write_text(POST_BUILD_HOOK.format(code=code, record=record))
    hook.chmod(0o755)
    results: dict[str, Any] = {}
    async with _serve(tmp_path, route, post_build_hook=hook, config_file=not inherited) as (url, root):
        common = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--log-format", "internal-json", "-v"]
        for name, (status, expr, extra) in POST_BUILD_CASES.items():
            code.write_text(f"{status}\n")
            rc, _out, err, _both = await run_subproc([*common, *extra, "--expr", expr], expected_retcode=None)
            err = err.replace(str(hook), "<hook>").replace(str(here), "<here>")
            lines = [line for line in err.splitlines() if not line.startswith("@nix ")]
            config = Path(f"{record}.conf").read_text().replace(str(hook), "<hook>").replace(str(here), "<here>")
            results[name] = rc, _activities(err), lines, config.splitlines()
    results["record"] = record.read_text().splitlines()
    results["valid"] = _rows(root)
    return results


@pytest.mark.parametrize("inherited", [False, True], ids=["dumped", "inherited"])
async def test_a_post_build_hook_runs_as_the_daemon_runs_it(tmp_path: Path, inherited: bool) -> None:
    """`runPostBuildHook` (`derivation-building-goal.cc:148`) after a build and after a check (`:1145`).

    The hook gets the derivation, its outputs and the settings in its environment, and each line it writes is
    a result of its own activity. The settings replace a `NIX_CONFIG` in the daemon's environment (`:165`).
    """
    before = fallthroughs("BuildDerivation")
    here = await _post_build_hooked(tmp_path, Side.pynixd, inherited=inherited)
    assert fallthroughs("BuildDerivation") == before, "the daemon built a post-build-hook build of the pynixd route"
    there = await _post_build_hooked(tmp_path, Side.daemon, inherited=inherited)

    for name in POST_BUILD_CASES:
        assert here[name][:3] == there[name][:3], name
        # The daemon dumps the client's `store` override, its own socket; pynixd keeps it from every build and
        # dumps its own store (the NIX-DEFECT of `KEPT_FROM_THE_DAEMON`, Lillecarl/nix#412).
        mine, theirs = ([line for line in dump[name][3] if not line.startswith("store = ")] for dump in (here, there))
        assert (sorted(set(mine) - set(theirs)), sorted(set(theirs) - set(mine))) == ([], []), name
        assert mine == theirs, name
        assert "store = local://<here>/store" in here[name][3], here[name][3]
    assert (here["record"], here["valid"]) == (there["record"], there["valid"])
    assert [here[name][0] for name in POST_BUILD_CASES] == [0, 0, 1], here
    assert len(here["record"]) == 3, here["record"]
    results = [e["fields"] for e in here["builds"][1] if e["action"] == "result"]
    assert results == [["one"], ["two"], ["tail\n"]], here["builds"][1]
    assert "post-build-hook = <hook>" in here["builds"][3], here["builds"][3]
    # The session sets `keep-going`, so this is the dump and no inherited `NIX_CONFIG`.
    assert "keep-going = false" in here["builds"][3], here["builds"][3]


def _chain(tag: str) -> tuple[str, str]:
    """A dependency and a top whose output refers to it, as two expressions."""
    dep = (
        f'derivation {{ name = "parity-repair-{tag}-dep"; system = builtins.currentSystem; builder = "/bin/sh"; '
        'args = [ "-c" "echo dep > $out" ]; }'
    )
    top = (
        f"let dep = {dep}; in "
        f'derivation {{ name = "parity-repair-{tag}-top"; system = builtins.currentSystem; builder = "/bin/sh"; '
        'args = [ "-c" "echo ${dep} > $out" ]; }'
    )
    return dep, top


# Each case breaks one path before `nix build --repair` of the top: none, the top, or the dependency.
REPAIRS = ("good", "top", "dep", "gone")


async def _repairs(tmp_path: Path, route: Side) -> dict[str, Any]:
    results: dict[str, Any] = {}
    async with _serve(tmp_path, route) as (url, root):
        common = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"]
        for tag in REPAIRS:
            dep_expr, top_expr = _chain(tag)
            _rc, top, _err, _both = await run_subproc([*common, "--expr", top_expr])
            _rc, dep, _err, _both = await run_subproc([*common, "--expr", dep_expr])
            files = {"top": root / "nix" / "store" / top.strip().rsplit("/", 1)[-1]}
            files["dep"] = root / "nix" / "store" / dep.strip().rsplit("/", 1)[-1]
            if tag in ("top", "dep"):
                files[tag].chmod(0o644)
                files[tag].write_bytes(b"corrupt\n")
            elif tag == "gone":
                files["dep"].unlink()
            rc, out, err, _both = await run_subproc(
                [*common, "--repair", "--print-build-logs", "--expr", top_expr], expected_retcode=None
            )
            contents = {name: path.read_text() if path.exists() else None for name, path in files.items()}
            results[tag] = rc, out.split(), err.replace(str(root), "<root>").splitlines(), contents
    results["valid"], results["refs"] = _rows(root)
    return results


async def test_a_repair_rebuilds_what_the_daemon_finds_corrupt(tmp_path: Path) -> None:
    """`nix build --repair` sends `BuildMode.REPAIR`: each output and its closure is checked, a bad one built again.

    `DerivationGoal` (`derivation-goal.cc:78`), `repairClosure` (`:277`) and `pathContentsGood` (`worker.cc:553`).
    Both routes check the same paths and print the same lines. The daemon then builds nothing and leaves the
    corrupt path (Lillecarl/nix#393); pynixd builds it again, so its client also reads `repairing outputs of`.
    """
    before = _sent("BuildPathsWithResults"), _sent("BuildDerivation"), fallthroughs("BuildDerivation")
    here = await _repairs(tmp_path, Side.pynixd)
    assert (_sent("BuildPathsWithResults"), _sent("BuildDerivation"), fallthroughs("BuildDerivation")) == before, (
        "pynixd's goals and sandbox repair every case"
    )
    there = await _repairs(tmp_path, Side.daemon)

    assert (here["valid"], here["refs"]) == (there["valid"], there["refs"])
    assert here["good"] == there["good"]
    for tag in REPAIRS:
        rc, out, err, contents = here[tag]
        daemon_rc, daemon_out, daemon_err, daemon_contents = there[tag]
        assert (rc, out) == (daemon_rc, daemon_out) == (0, out), (here[tag], there[tag])
        assert [line for line in err if not line.startswith("repairing outputs of ")] == daemon_err, (
            here[tag],
            there[tag],
        )
        assert contents["dep"] == "dep\n", here[tag]
        assert (contents["top"] or "").strip().endswith(f"-parity-repair-{tag}-dep"), here[tag]
        if tag != "good":
            assert daemon_contents != contents, there[tag]
            assert any(line.startswith("repairing outputs of ") for line in err), here[tag]
    assert any("is corrupted or missing!" in line for line in here["top"][2]), here["top"]
    assert any("found corrupted or missing path" in line for line in here["gone"][2]), here["gone"]


async def _opaque_repair(tmp_path: Path, route: Side) -> tuple[int, list[str], list[str]]:
    async with _serve(tmp_path, route) as (url, root):
        common = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"]
        dep_expr, _top_expr = _chain("opaque")
        _rc, dep, _err, _both = await run_subproc([*common, "--expr", dep_expr])
        rc, out, err, _both = await run_subproc([*common, "--repair", dep.strip()], expected_retcode=None)
    return rc, out.split(), err.replace(str(root), "<root>").splitlines()


async def test_a_repair_of_a_store_path_substitutes_it_as_the_daemon_does(tmp_path: Path) -> None:
    """`nix build --repair <path>`: a substitution with repair alone (`worker.cc:138`), so a good path fails here."""
    before = _sent("BuildPathsWithResults")
    here = await _opaque_repair(tmp_path, Side.pynixd)
    assert _sent("BuildPathsWithResults") == before, "pynixd's goals repair a store path"
    there = await _opaque_repair(tmp_path, Side.daemon)

    assert here == there
    assert here[0] != 0, here
    assert any("there is no substituter that can build it" in line for line in here[2]), here


async def _verify_repair(tmp_path: Path, route: Side) -> dict[str, Any]:
    async with _serve(tmp_path, route) as (url, root):
        common = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"]
        dep_expr, top_expr = _chain("verify")
        _rc, top, _err, _both = await run_subproc([*common, "--expr", top_expr])
        _rc, dep, _err, _both = await run_subproc([*common, "--expr", dep_expr])
        source = tmp_path / route.name / "parity-verify-source"
        source.write_text("source\n")
        _rc, added, _err, _both = await run_subproc([NIX_BIN, "store", "add-file", "--store", url, str(source)])
        files = {
            name: root / "nix" / "store" / path.strip().rsplit("/", 1)[-1]
            for name, path in (("top", top), ("dep", dep), ("source", added))
        }
        for name in ("top", "source"):
            files[name].chmod(0o644)
            files[name].write_bytes(b"corrupt\n")
        files["dep"].unlink()
        rc, _out, err, _both = await run_subproc(
            [str(NIX_BIN.parent / "nix-store"), "--store", url, "--verify", "--check-contents", "--repair"],
            expected_retcode=None,
        )
        contents = {name: path.read_text() if path.exists() else None for name, path in files.items()}
    valid, refs = _rows(root)
    return {
        "rc": rc,
        "err": err.replace(str(root), "<root>").splitlines(),
        "contents": contents,
        "valid": valid,
        "refs": refs,
    }


async def test_verify_repair_rebuilds_what_the_daemon_finds_corrupt(tmp_path: Path) -> None:
    """`nix-store --verify --check-contents --repair`: `repairPath` (`build/entry-points.cc:118`) for each bad path.

    A modified output and a lost one that a valid path refers to build again from their derivers
    (`local-store.cc:1438`, `:1551`); a modified source has none, and "cannot repair path" is an error. Both
    routes print the same lines; the daemon builds nothing (Lillecarl/nix#393), pynixd restores both outputs.
    """
    before = _sent("VerifyStore"), _sent("BuildPathsWithResults"), _sent("BuildDerivation")
    here = await _verify_repair(tmp_path, Side.pynixd)
    assert (_sent("VerifyStore"), _sent("BuildPathsWithResults"), _sent("BuildDerivation")) == before, (
        "pynixd verifies and repairs"
    )
    there = await _verify_repair(tmp_path, Side.daemon)

    assert (here["rc"], here["valid"], here["refs"]) == (there["rc"], there["valid"], there["refs"])
    # The daemon still lacks the dependency when the top's repair checks it again, and says so a second time.
    missing = [
        i for i, line in enumerate(there["err"]) if "-parity-repair-verify-dep' is corrupted or missing!" in line
    ]
    assert len(missing) == 2, there["err"]
    expected = there["err"][: missing[1]] + there["err"][missing[1] + 1 :]
    assert [line for line in here["err"] if not line.startswith("repairing outputs of ")] == expected, (
        here["err"],
        there["err"],
    )
    assert here["rc"] != 0, here
    assert any("cannot repair path" in line for line in here["err"]), here["err"]
    assert here["contents"]["dep"] == "dep\n", here
    assert (here["contents"]["top"] or "").strip().endswith("-parity-repair-verify-dep"), here
    assert here["contents"]["source"] == there["contents"]["source"] == "corrupt\n"
    assert (there["contents"]["top"], there["contents"]["dep"]) == ("corrupt\n", None), there


# `recursive.nix` of Nix's functional suite, with what the sandbox has: a shell and no other program.
RECURSIVE = """
let
  nix = builtins.storePath "@NIX@";
  inner = builtins.toFile "parity-inner.nix" ''
    derivation { name = "parity-inner"; system = builtins.currentSystem; builder = "/bin/sh";
      args = [ "-c" "echo $fnord blaat > $out" ]; fnord = builtins.toFile "fnord" "fnord"; }
  '';
in derivation {
  name = "parity-recursive"; system = builtins.currentSystem; builder = "/bin/sh";
  requiredSystemFeatures = [ "recursive-nix" ];
  PATH = "${nix}/bin";
  dummy = builtins.toFile "dummy" "bla bla";
  unreachable = builtins.unsafeDiscardStringContext (builtins.toFile "unreachable" "x");
  inherit inner;
  args = [ (builtins.toFile "parity-recursive.sh" ''
    set -e
    opts="--extra-experimental-features nix-command"
    nix $opts path-info $dummy
    nix $opts build --no-link $dummy
    if nix $opts path-info $unreachable; then exit 10; fi
    if nix $opts build --no-link $unreachable; then exit 11; fi
    echo foobar > foobar
    foobar=$(nix $opts store add-path ./foobar)
    nix $opts path-info $foobar
    echo $foobar $dummy > names
    scanned=$(nix $opts store add --scan --name parity-scanned ./names)
    n=0
    for p in $(nix $opts path-info --all); do n=$((n+1)); done
    inner1=$(nix $opts build --no-link --print-out-paths --file $inner)
    nix $opts key generate-secret --key-name k > key
    signed=$(nix $opts store sign --key-file ./key $dummy 2>&1 || true)
    echo "$foobar $inner1 $n" > $out
    nix $opts path-info --json $inner1 >> $out
    echo "$signed" >> $out
    echo "scanned: $(nix-store -q --references $scanned)" >> $out
  '') ];
}
"""


def _nix_store_path(binary: Path = NIX_BIN) -> str:
    return "/".join(os.path.realpath(binary).split("/")[:4])


async def _recursive(tmp_path: Path, route: Side) -> dict[str, Any]:
    nix = _nix_store_path()
    async with _serve(tmp_path, route, experimental_features=("recursive-nix",)) as (url, root):
        await run_subproc([NIX_BIN, "copy", "--no-check-sigs", "--to", url, nix])
        _rc, out, err, _both = await run_subproc(
            [
                NIX_BIN,
                "build",
                "--store",
                url,
                "--impure",
                "--no-link",
                "--print-out-paths",
                "--print-build-logs",
                "--expr",
                RECURSIVE.replace("@NIX@", nix),
            ]
        )
        top = out.strip()
        _rc, info, _err, _both = await run_subproc([NIX_BIN, "path-info", "--store", url, "--json", "--recursive", top])
        contents = (root / top.lstrip("/")).read_text()
    valid, refs = _rows(root)
    return {
        "top": top,
        "contents": contents,
        "info": _without_times(json.loads(info)),
        "valid": valid,
        "refs": refs,
        "log": [line for line in err.splitlines() if line.startswith("parity-")],
    }


async def test_planners_at_once_add_their_chains_of_derivations(tmp_path: Path) -> None:
    """pydd's planners add hundreds of `.drv` files through the sandbox's socket at once (`tests/_conftest/planner.py`)."""
    nix = _nix_store_path()
    async with _serve(tmp_path, Side.pynixd, experimental_features=("recursive-nix",)) as (url, root):
        await run_subproc([NIX_BIN, "copy", "--no-check-sigs", "--to", url, nix])
        lasts: dict[str, str] = {}

        async def plan(name: str) -> None:
            command = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"]
            _rc, out, _err, _both = await run_subproc([*command, "--expr", planner.expression(name, nix)])
            lasts[name] = (root / out.strip().lstrip("/")).read_text().strip()

        async with anyio.create_task_group() as tg:
            for i in range(planner.PLANNERS):
                tg.start_soon(plan, f"parity-plan{i}")
        valid, refs = _rows(root)
    paths = {row[0] for row in valid}
    for name, last in sorted(lasts.items()):
        assert planner.missing(name, last, paths, set(refs)) is None, planner.missing(name, last, paths, set(refs))
    assert len(lasts) == planner.PLANNERS


async def test_a_recursive_nix_build_builds_what_the_daemon_builds(tmp_path: Path) -> None:
    """`startDaemon` (`derivation-builder.cc:1153`) serves a `RestrictedStore` (`restricted-store.cc`) in the sandbox.

    The builder reaches its inputs and what it adds or builds, and nothing else (`recursive.sh`).
    """
    before = fallthroughs("BuildDerivation")
    here = await _recursive(tmp_path, Side.pynixd)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox builds a recursive-nix derivation"
    there = await _recursive(tmp_path, Side.daemon)

    for key in ("top", "contents", "info", "valid", "refs", "log"):
        assert here[key] == there[key], (key, here[key], there[key])
    first, *_info = here["contents"].splitlines()
    foobar, inner1, count = first.split()
    assert foobar.endswith("-foobar") and inner1.endswith("-parity-inner"), first
    assert int(count) > 2, first
    # `Store::unsupported` names the restricted store.
    assert "operation 'addSignatures' is not supported by store" in here["contents"], here["contents"]
    # `AddToStoreScanning` (`add-scanning.sh` of Nix 2.36): the daemon finds the references by itself.
    assert foobar in here["contents"].partition("scanned: ")[2], here["contents"]
    assert {foobar, inner1} <= set(here["info"][here["top"]]["references"]), here["info"]


# `builder-rpc-v0` of Nix's master branch: the builder adds each output and submits it, and sees no output path.
RPC = """
let nix = builtins.storePath "@NIX@"; in
derivation {
  name = "parity-rpc"; system = builtins.currentSystem; builder = "/bin/sh";
  __contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";
  outputs = [ "out" "dev" ];
  requiredSystemFeatures = [ "builder-rpc-v0" ];
  PATH = "${nix}/bin";
  dummy = builtins.toFile "dummy" "bla bla";
  args = [ (builtins.toFile "parity-rpc.sh" ''
    set -e
    o="--extra-experimental-features nix-command --extra-experimental-features dynamic-derivations"
    refused=$(nix $o path-info $dummy 2>&1 || true)
    echo "dev of $dummy" > dev
    dev=$(nix $o store add --scan --name parity-rpc-dev ./dev)
    nix $o store submit-output $dev dev
    duplicate=$(nix $o store submit-output $dev dev 2>&1 || true)
    plain=$(nix $o store add --name parity-rpc-plain ./dev)
    printf '%s\\n' "out:$out" "$dev" "$plain" "$refused" "$duplicate" > out
    out=$(nix $o store add --scan --name parity-rpc ./out)
    nix $o store submit-output $out out
  '') ];
}
"""


async def _rpc(tmp_path: Path, route: Side, nix_bin: Path) -> dict[str, Any]:
    nix = _nix_store_path(nix_bin)
    features = ("ca-derivations", "dynamic-derivations")
    matrix = {system: set(fs) | {"builder-rpc-v0"} for system, fs in _NO_PROBE_FEATURE_MATRIX.items()}
    async with _serve(tmp_path, route, experimental_features=features, nix_bin=nix_bin, feature_matrix=matrix) as (
        url,
        root,
    ):
        await run_subproc([nix_bin, "copy", "--no-check-sigs", "--to", url, nix])
        _rc, out, err, _both = await run_subproc(
            [
                nix_bin,
                "build",
                "--store",
                url,
                "--extra-experimental-features",
                " ".join(features),
                "--impure",
                "--no-link",
                "--print-out-paths",
                "--print-build-logs",
                "--expr",
                RPC.replace("@NIX@", nix),
            ]
        )
        paths = out.split()
        _rc, info, _err, _both = await run_subproc(
            [nix_bin, "path-info", "--store", url, "--json", "--recursive", *paths]
        )
        contents = {path: (root / path.lstrip("/")).read_text() for path in paths}
    trace = store_rows(
        root / "nix/var/nix/db/db.sqlite",
        "SELECT drvPath, outputName, outputPath, signatures FROM BuildTraceV3 ORDER BY drvPath, outputName",
    )
    valid, refs = _rows(root)
    return {
        "paths": paths,
        "contents": contents,
        "info": _without_times(json.loads(info)),
        "valid": valid,
        "refs": refs,
        "trace": trace,
        "log": [line for line in err.splitlines() if line.startswith("parity-")],
    }


async def test_a_builder_rpc_build_builds_what_the_daemon_builds(tmp_path: Path) -> None:
    """`startDaemon` with `RecursiveSubmitted` (`unix-derivation-builder.cc:672`) and `checkSubmittedOutputs`
    (`derivation-builder-impl.cc:715`): the builder submits its outputs over the allowlist of `daemon.cc:329`."""
    if NIX_GIT_BIN is None:
        pytest.skip("NIX_GIT_BIN names no Nix of the master branch")
    before = fallthroughs("BuildDerivation")
    here = await _rpc(tmp_path, Side.pynixd, NIX_GIT_BIN)
    assert fallthroughs("BuildDerivation") == before, "pynixd's sandbox builds a builder-rpc-v0 derivation"
    there = await _rpc(tmp_path, Side.daemon, NIX_GIT_BIN)

    for key in ("paths", "contents", "info", "valid", "refs", "trace", "log"):
        assert here[key] == there[key], (key, here[key], there[key])
    dev, out = sorted(here["paths"], key=lambda p: not p.endswith("-dev"))
    lines = here["contents"][out].splitlines()
    assert lines[:2] == ["out:", dev], lines
    assert "not allowed inside derivation" in here["contents"][out], lines
    assert "duplicate output" in here["contents"][out], lines
    assert dev in here["info"][out]["references"], here["info"]
    assert {row[1] for row in here["trace"]} >= {"out", "dev"}, here["trace"]


RPC_SCRIPT = """
set -e
o="--extra-experimental-features nix-command --extra-experimental-features dynamic-derivations"
echo built > f
p=$(nix $o store add --scan --name @NAME@ ./f)
nix $o store submit-output $p out
"""


def _rpc_drv(name: str, attrs: str, script: str = RPC_SCRIPT) -> str:
    return f"""
let nix = builtins.storePath "@NIX@"; in
derivation {{
  name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh";
  requiredSystemFeatures = [ "builder-rpc-v0" ];
  PATH = "${{nix}}/bin";
  args = [ "-c" ''{script.replace("@NAME@", name)}'' ];
  {attrs}
}}
"""


_FLOATING = '__contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";'

RPC_CASES: dict[str, tuple[str, tuple[str, ...]]] = {
    # `startDaemon` requires the feature (`unix-derivation-builder.cc:675`). The guest's own config enables it,
    # so the store reads a config file that does not.
    "no-dynamic-derivations": (
        _rpc_drv("rpc-no-dyn", '__contentAddressed = true; outputHashMode = "flat"; outputHashAlgo = "sha256";'),
        ("nix-command", "ca-derivations"),
    ),
    # `Derivation::checkInvariants` (`derivations.cc:398`) and `startBuild` (`unix-derivation-builder.cc:355`).
    "input-addressed": (
        _rpc_drv("rpc-input-addressed", ""),
        ("nix-command", "ca-derivations", "dynamic-derivations"),
    ),
    # `checkCAOutput` (`derivation-check.cc:53`): a floating output added flat, where the derivation says NAR.
    "floating-method": (
        _rpc_drv("rpc-floating-method", _FLOATING, RPC_SCRIPT.replace("--scan", "--mode flat")),
        ("nix-command", "ca-derivations", "dynamic-derivations"),
    ),
    # `checkOutputs` (`derivation-check.cc:106`): the submitted path's name is not the output's.
    "wrong-name": (
        _rpc_drv("rpc-wrong-name", _FLOATING, RPC_SCRIPT.replace("--name @NAME@", "--name other")),
        ("nix-command", "ca-derivations", "dynamic-derivations"),
    ),
}


async def _rpc_case(
    tmp_path: Path, route: Side, case: str, nix_bin: Path, cases: dict[str, tuple[str, tuple[str, ...]]] = RPC_CASES
) -> dict[str, Any]:
    expr, features = cases[case]
    nix = _nix_store_path(nix_bin)
    spec_args: dict[str, Any] = {"managed": True} if route is Side.pynixd else {}
    serve = tmp_path / case
    serve.mkdir(exist_ok=True)
    async with _serve(
        serve,
        route,
        experimental_features=features,
        settings={"system_features": ["builder-rpc-v0"]},
        config_file=True,
        nix_bin=nix_bin,
        feature_matrix={system: set(fs) | {"builder-rpc-v0"} for system, fs in _NO_PROBE_FEATURE_MATRIX.items()},
        **spec_args,
    ) as (url, root):
        await run_subproc([nix_bin, "copy", "--no-check-sigs", "--to", url, nix])
        rc, out, err, _both = await run_subproc(
            [
                *(nix_bin, "build", "--store", url, "--extra-experimental-features", " ".join(features)),
                *("--impure", "--no-link", "--print-out-paths", "--expr", expr.replace("@NIX@", nix)),
            ],
            expected_retcode=None,
        )
        info = None
        if rc == 0:
            _rc, text, _err, _both = await run_subproc([nix_bin, "path-info", "--store", url, "--json", *out.split()])
            info = _without_times(json.loads(text))
    trace = None
    if rc == 0:
        trace = store_rows(
            root / "nix/var/nix/db/db.sqlite",
            "SELECT outputName, outputPath FROM BuildTraceV3 ORDER BY outputName",
        )
    return {"rc": rc, "errors": _errors(err) if rc else [], "paths": out.split(), "info": info, "trace": trace}


@pytest.mark.parametrize("case", sorted(RPC_CASES))
async def test_a_builder_rpc_edge_answers_as_the_daemon_with_no_daemon(tmp_path: Path, case: str) -> None:
    """Nix master's daemon is the reference; pynixd runs no daemon."""
    if NIX_GIT_BIN is None:
        pytest.skip("NIX_GIT_BIN names no Nix of the master branch")
    there = await _rpc_case(tmp_path, Side.daemon, case, NIX_GIT_BIN)
    here = await _rpc_case(tmp_path, Side.pynixd, case, NIX_GIT_BIN)
    assert here == there, {"pynixd": here, "daemon": there}


RPC_FIXED_HASH = "sha256-DcbzN2JsXZlsWHQT6RaqEgd3UTovcqd8BGmBh0m+A/A="
"""The NAR hash of the file `RPC_SCRIPT` adds, `built` and a newline."""

RPC_PYNIXD_ONLY: dict[str, tuple[str, tuple[str, ...]]] = {
    "fixed": (
        _rpc_drv("rpc-fixed", f'outputHashMode = "recursive"; outputHash = "{RPC_FIXED_HASH}";'),
        ("nix-command", "ca-derivations", "dynamic-derivations"),
    ),
    # The NAR of `f` hashes to what the flat output names, so only the method tells them apart.
    "fixed-method": (
        _rpc_drv("rpc-fixed-method", f'outputHashMode = "flat"; outputHash = "{RPC_FIXED_HASH}";'),
        ("nix-command", "ca-derivations", "dynamic-derivations"),
    ),
    "unknown-output": (
        _rpc_drv("rpc-unknown", _FLOATING, RPC_SCRIPT + "nix $o store submit-output $p bogus\n"),
        ("nix-command", "ca-derivations", "dynamic-derivations"),
    ),
    "impure": (
        _rpc_drv("rpc-impure", '__impure = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";'),
        ("nix-command", "ca-derivations", "dynamic-derivations", "impure-derivations"),
    ),
}


async def test_a_builder_rpc_fixed_output_builds_with_no_daemon(tmp_path: Path) -> None:
    """Nix master's daemon never ends this build: the goal's output lock and the builder's add of the same path
    wait for each other (`derivation-building-goal.cc:421`, `local-store.cc:1314`; Lillecarl/nix#415). pynixd
    builds it, and registers the realisation `checkSubmittedOutputs` registers (`derivation-builder-impl.cc:758`).
    """
    if NIX_GIT_BIN is None:
        pytest.skip("NIX_GIT_BIN names no Nix of the master branch")
    expr, features = RPC_PYNIXD_ONLY["fixed"]
    nix = _nix_store_path(NIX_GIT_BIN)
    _rc, wanted, _err, _both = await run_subproc(
        [
            # Read-only: the guest's daemon is Nix 2.35, whose `checkInvariants` refuses a derivation with no `out`.
            *(NIX_GIT_BIN, "eval", "--read-only", "--raw", "--extra-experimental-features", " ".join(features)),
            "--impure",
            *("--expr", f"({expr.replace('@NIX@', nix)}).outPath"),
        ]
    )
    here = await _rpc_case(tmp_path, Side.pynixd, "fixed", NIX_GIT_BIN, RPC_PYNIXD_ONLY)
    assert here["rc"] == 0, here
    assert here["paths"] == [wanted], here
    assert here["info"][wanted]["references"] == [], here["info"]
    assert here["trace"] == [("out", wanted)], here


@pytest.mark.parametrize(
    ("case", "error"),
    [
        ("fixed-method", "was hashed with method 'nar', expected 'flat'"),
        ("unknown-output", "submitted unknown output 'bogus' (Valid outputs are [out])"),
        ("impure", "The builder-rpc-v0 feature may not be used with impure derivations"),
    ],
)
async def test_a_builder_rpc_submission_nix_misses_is_refused(tmp_path: Path, case: str, error: str) -> None:
    """`checkCAOutput` trusts a fixed output's method, and the unknown-output error lists the submitted outputs
    (`derivation-check.cc:26`, `:102`; Lillecarl/nix#416). pynixd refuses the first and names the valid outputs.
    An impure output aborts the worker (`derivation-builder-impl.cc:744`; Lillecarl/nix#417); pynixd refuses it."""
    if NIX_GIT_BIN is None:
        pytest.skip("NIX_GIT_BIN names no Nix of the master branch")
    here = await _rpc_case(tmp_path, Side.pynixd, case, NIX_GIT_BIN, RPC_PYNIXD_ONLY)
    assert here["rc"] == 1, here
    assert error in "\n".join(here["errors"]), here["errors"]
