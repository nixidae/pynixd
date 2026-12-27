"""`enforce_sandbox`: a trusted client on a direct connection cannot build outside the sandbox. nixidae/nixidae#2314.

Each case runs twice. Without the setting the client gets what it asks for, which shows that the case is a way out of
the sandbox, and with it the build is sandboxed or refused. The store is at `NIX_STORE_DIR`, not at a chroot root: a
chroot store always sandboxes, so it would pass without the setting.
"""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import local_store_for
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side
from tests.conftest import make_test_spec, run_subproc
from tests.functional.test_build_without_sandbox import ALONE, PROBE, _drv, _keep_store_dirs, _serve

if TYPE_CHECKING:
    from collections.abc import Mapping

__all__ = ["_keep_store_dirs"]

ROOT = Path(__file__).resolve().parents[2]


async def _build(
    tmp_path: Path, expr: str, client: Mapping[str, str], *, enforce: bool, features: tuple[str, ...] = ()
) -> tuple[int, str]:
    """Build *expr* as a trusted client with the settings *client*: the exit code, and what Nix printed."""
    async with _serve(tmp_path, Side.pynixd, "true", experimental_features=features, enforce_sandbox=enforce) as (
        nix,
        env,
        _state,
    ):
        options = [word for name, value in client.items() for word in ("--option", name, value)]
        rc, _out, _err, both = await run_subproc(
            [*nix[:1], "build", *nix[1:], "--no-link", "--print-build-logs", *options, "--expr", expr],
            expected_retcode=None,
            env=dict(env),
            nix_config=ALONE,
        )
    return rc, both


@pytest.mark.parametrize("sandbox", ["false", "relaxed"])
async def test_a_client_does_not_turn_the_sandbox_off(tmp_path: Path, sandbox: str) -> None:
    """A fixed output leaves the sandbox under `relaxed` too; its wrong hash fails the build after it ran."""
    fake = "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
    fixed = f'outputHashMode = "flat"; outputHashAlgo = "sha256"; outputHash = "{fake}";'
    expr = _drv("enforced-fixed", PROBE, fixed)
    _rc, there = await _build(tmp_path, expr, {"sandbox": sandbox}, enforce=False)
    assert "built on host" in there

    _rc, here = await _build(tmp_path, expr, {"sandbox": sandbox}, enforce=True)
    assert "built on chroot" in here
    assert "built on host" not in here
    assert "ignoring the setting 'sandbox'" in here


async def test_a_client_that_repeats_the_store_s_own_value_hears_nothing(tmp_path: Path) -> None:
    rc, here = await _build(tmp_path, _drv("enforced-plain", PROBE), {"sandbox": "true"}, enforce=True)
    assert rc == 0, here
    assert "built on chroot" in here
    assert "ignoring the setting" not in here


async def test_a_derivation_does_not_leave_the_sandbox_by_itself(tmp_path: Path) -> None:
    expr = _drv("enforced-nochroot", PROBE, "__noChroot = true;")
    rc, there = await _build(tmp_path, expr, {"sandbox": "relaxed"}, enforce=False)
    assert rc == 0, there
    assert "built on host" in there

    rc, here = await _build(tmp_path, expr, {"sandbox": "relaxed"}, enforce=True)
    assert rc != 0
    assert "built on" not in here
    assert "'__noChroot' set, and this store builds only in the sandbox ('enforce_sandbox')" in here


@pytest.mark.parametrize("name", ["sandbox-paths", "extra-sandbox-paths"])
async def test_a_client_does_not_bind_a_directory_of_the_machine(tmp_path: Path, name: str) -> None:
    host = tmp_path / "of-the-machine"
    host.mkdir()
    (host / "file").touch()
    # `sandbox-paths` replaces the store's own, so it names the shell again.
    shell = Path("/bin/sh").resolve()
    value = f"/machine={host}" + (f" /bin/sh={shell} /nix/store" if name == "sandbox-paths" else "")
    expr = _drv("enforced-paths", "if [ -e /machine/file ]; then echo sees it; else echo is alone; fi\necho > $out")
    rc, there = await _build(tmp_path, expr, {name: value}, enforce=False)
    assert rc == 0, there
    assert "sees it" in there

    rc, here = await _build(tmp_path, expr, {name: value}, enforce=True)
    assert rc == 0, here
    assert "is alone" in here
    # Nix's client adds the `extra-` words to its own `sandbox-paths` and sends that one.
    assert "ignoring the setting 'sandbox-paths'" in here


async def test_a_client_runs_no_program_on_the_machine_after_its_build(tmp_path: Path) -> None:
    ran = tmp_path / "ran"
    hook = tmp_path / "hook"
    hook.write_text(f"#!{sys.executable}\nopen({str(ran)!r}, 'w').close()\n")
    hook.chmod(0o755)
    expr = _drv("enforced-hook", "echo > $out")
    rc, there = await _build(tmp_path, expr, {"post-build-hook": str(hook)}, enforce=False)
    assert rc == 0, there
    assert ran.exists()
    ran.unlink()

    rc, here = await _build(tmp_path, expr, {"post-build-hook": str(hook)}, enforce=True)
    assert rc == 0, here
    assert not ran.exists()
    assert "ignoring the setting 'post-build-hook'" in here


async def test_a_client_s_external_builder_does_not_run(tmp_path: Path) -> None:
    ran = tmp_path / "ran"
    program = tmp_path / "program"
    program.write_text(f"#!{sys.executable}\nopen({str(ran)!r}, 'w').close()\nprint('\\x02', flush=True)\n")
    program.chmod(0o755)
    builders = json.dumps([{"systems": ["x68_46-xunil"], "program": str(program), "args": []}])
    expr = 'derivation { name = "enforced-external"; system = "x68_46-xunil"; builder = "/bin/sh"; }'
    client = {"extra-experimental-features": "external-builders", "external-builders": builders}
    # It writes no output, so the build fails either way; what counts is whether the machine ran it.
    await _build(tmp_path, expr, client, enforce=False, features=("external-builders",))
    assert ran.exists()
    ran.unlink()

    rc, _here = await _build(tmp_path, expr, client, enforce=True, features=("external-builders",))
    assert rc != 0
    assert not ran.exists()


async def test_a_client_sends_no_build_to_another_store_of_this_machine(tmp_path: Path) -> None:
    builders = {"builders": f"{tmp_path / 'other'} - - 1 1", "max-jobs": "0"}
    rc, here = await _build(tmp_path, _drv("enforced-elsewhere", PROBE), builders, enforce=True)
    assert rc != 0
    assert "built on" not in here
    assert "enforce_sandbox" in here
    assert not (tmp_path / "other").exists()


async def test_a_store_whose_nix_conf_lowers_the_sandbox_does_not_start(tmp_path: Path) -> None:
    """nix.conf and `NIX_CONFIG` are not in the store's spec, so only the start sees them."""
    config = for_test_store(substituters=())
    config.sandbox = None
    spec = make_test_spec(
        store_path=tmp_path / "local",
        no_probe=True,
        nix_config=config,
        extra_env={"NIX_CONFIG": f"{config.to_nix_config_env()}\nsandbox = relaxed"},
        enforce_sandbox=True,
    )
    with pytest.raises(BaseException, match="sandbox = relaxed") as raised:
        async with Server(
            stores={StoreId("local"): local_store_for(spec)},
            unix_path=tmp_path / "pynixd.sock",
            ssh_port=None,
            http_port=None,
        ):
            pass
    assert "enforce_sandbox" in str(raised.value)


async def test_a_build_fails_when_the_kernel_makes_no_sandbox(tmp_path: Path) -> None:
    """Nix's daemon builds on the machine then, by default and with no word (`sandbox-fallback`)."""
    unshare = shutil.which("unshare")
    assert unshare is not None
    out = tmp_path / "results.json"
    with anyio.fail_after(110):
        # `python -m` finds `tests` from its working directory.
        await run_subproc(
            [unshare, "--mount", "--map-root-user", "--wd", ROOT, sys.executable, "-m",
             "tests.functional._no_user_namespaces", tmp_path, out],
        )  # fmt: skip
    before, after = json.loads(out.read_text())
    assert before["rc"] == 0, before["output"][-800:]
    assert "built on chroot" in before["output"]
    assert after["rc"] != 0
    assert "built on" not in after["output"], after["output"][-800:]
