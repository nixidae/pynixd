"""`enforce_sandbox`: a trusted client on a direct connection cannot build outside the sandbox. nixidae/nixidae#2314.

Each case runs twice. Without the setting the client gets what it asks for, which shows that the case is a way out of
the sandbox, and with it the build is sandboxed or refused. The store is at `NIX_STORE_DIR`, not at a chroot root: a
chroot store always sandboxes, so it would pass without the setting.
"""

from __future__ import annotations

import contextlib
import json
import shutil
import sys
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec, SSHSubprocessStoreSpec
from pynixd.connection import Connection
from pynixd.serde import BuildResultStatus
from pynixd.store import SSHSubprocessStore, local_engine_store, local_store_for
from pynixd.store.base import get_current_system
from pynixd.store.probe import probe_request
from pynixd.unix_socket import open_unix_connection
from pynixd.wire import UnixNixReader, UnixNixWriter
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional.test_build_without_sandbox import ALONE, PROBE, _drv, _keep_store_dirs, _serve

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping

    from pynixd.serde import BuildDerivationRequest, BuildDerivationResponse
    from pynixd.store.served import ServedLocalStore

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


async def test_a_store_that_requires_its_own_proc_does_not_start_without_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def masked(_scratch: Path) -> bool:
        return False

    monkeypatch.setattr(local_engine_store, "fresh_proc_here", masked)
    store = local_store_for(make_test_spec(store_path=tmp_path / "local", no_probe=True, require_own_proc=True))
    with pytest.raises(BaseException, match="require_own_proc"):
        async with Server(
            stores={StoreId("local"): store}, unix_path=tmp_path / "pynixd.sock", ssh_port=None, http_port=None
        ):
            pass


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


@contextlib.asynccontextmanager
async def _with_a_machine(
    tmp_path: Path, *, enforce: bool, in_bucket: bool
) -> AsyncIterator[tuple[Path, ServedLocalStore]]:
    """A store with one builder that the administrator configured and that has no `enforce_sandbox`: the store's
    socket, and the builder's store."""
    ssh_key = asyncssh.generate_private_key("ssh-ed25519")
    admin_keys = tmp_path / "admin_keys"
    admin_keys.write_bytes(ssh_key.export_public_key())
    relaxed = for_test_store(substituters=())
    relaxed.sandbox = "relaxed"
    machine = local_store_for(
        make_test_spec(store_id="m-local", store_path=tmp_path / "machine", no_probe=True, nix_config=relaxed)
    )
    bucket = None
    if in_bucket:
        secret = tmp_path / "bucket.sec"
        _rc, key, _err, _both = await run_subproc([NIX_BIN, "key", "generate-secret", "--key-name", "enforced"])
        secret.write_text(key.strip())
        bucket = LocalBinaryCacheSpec(path=tmp_path / "cache", secret_key=secret)
    own = local_store_for(
        make_test_spec(
            store_id="local",
            store_path=tmp_path / "own",
            no_probe=True,
            managed=True,
            nix_config=for_test_store(substituters=()),
            bucket=bucket,
            enforce_sandbox=enforce,
        )
    )
    async with Server(
        stores={StoreId("local"): machine}, ssh_port=0, http_port=None, ssh_admin_keys=[admin_keys]
    ) as far:
        builder = SSHSubprocessStore(
            SSHSubprocessStoreSpec(
                store_id=StoreId("machine"),
                host="127.0.0.1",
                port=far.port,
                username=far.username,
                client_keys=[ssh_key],
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
            )
        )
        # Not `tmp_path`: a unix socket path holds at most 107 bytes.
        with tempfile.TemporaryDirectory(prefix="pynixd-enforced-") as directory:
            sock = Path(directory) / "sock"
            async with Server(
                stores={StoreId("local"): own, StoreId("machine"): builder},
                unix_path=sock,
                ssh_port=None,
                http_port=None,
            ):
                yield sock, machine


async def _build_derivation(sock: Path, request: BuildDerivationRequest) -> BuildDerivationResponse:
    """Op 36, as another pynixd or Nix's build hook sends it."""
    link = await open_unix_connection(sock)
    conn = Connection(UnixNixReader(link, identifier="test"), UnixNixWriter(link, identifier="test"), "test")
    await conn.connect()
    try:
        response: BuildDerivationResponse = await conn.call(request, raise_on_error=True)
    finally:
        await conn.close()
    return response


@pytest.mark.parametrize("in_bucket", [False, True], ids=["disk", "bucket"])
@pytest.mark.parametrize("enforce", [False, True], ids=["open", "enforced"])
async def test_no_other_machine_gets_a_build_that_leaves_the_sandbox(
    tmp_path: Path, *, enforce: bool, in_bucket: bool
) -> None:
    """The store refuses it itself: the client hears it once, and no builder has to refuse it.

    `max-jobs = 0` sends the goal's build to the machine, where the store on a disk would build it itself.
    """
    direct = probe_request("direct", get_current_system(), "", ["-c", "echo > $out"], {"__noChroot": "1"})
    expr = _drv("enforced-far", "echo > $out", "__noChroot = true;")
    async with _with_a_machine(tmp_path, enforce=enforce, in_bucket=in_bucket) as (sock, machine):
        rc, _out, _err, here = await run_subproc(
            [NIX_BIN, "build", "--store", f"unix://{sock}", "--impure", "--no-link", "--max-jobs", "0", "--expr", expr],
            expected_retcode=None,
            nix_config=ALONE,
        )
        response = await _build_derivation(sock, direct)
        built = {path.name.split("-", 1)[1] for path in await machine.engine.query_all_valid_paths()}
    reason = "set, and this store builds only in the sandbox"
    if not enforce:
        assert rc == 0, here
        assert response.result.status == BuildResultStatus.BUILT, response.result.error_msg
        assert {"enforced-far", "direct"} <= built
        return
    assert rc != 0
    assert not built & {"enforced-far", "direct"}
    assert reason in here, here
    assert "retrying elsewhere" not in here
    assert reason in response.result.error_msg
    # Of this machine, not of the derivation: the pynixd that asked may have a builder without the rule.
    assert response.result.status == BuildResultStatus.MISC_FAILURE


@pytest.mark.parametrize("in_bucket", [False, True], ids=["disk", "bucket"])
async def test_an_output_that_is_there_needs_no_sandbox(tmp_path: Path, *, in_bucket: bool) -> None:
    """Nix looks for the outputs first and refuses a build only then. The machine does not hear of it: it would
    build the output again."""
    there = tmp_path / "enforced-there"
    there.write_text("there\n")
    request = probe_request("there", get_current_system(), "", ["-c", "echo > $out"], {"__noChroot": "1"})
    async with _with_a_machine(tmp_path, enforce=True, in_bucket=in_bucket) as (sock, machine):
        _rc, added, _err, _both = await run_subproc(
            [NIX_BIN, "store", "add", "--store", f"unix://{sock}", there], nix_config=ALONE
        )
        request.derivation.outputs["out"] = request.derivation.outputs["out"].model_copy(update={"path": added.strip()})
        response = await _build_derivation(sock, request)
        built = await machine.engine.query_path_info(added.strip())
    assert response.result.status == BuildResultStatus.ALREADY_VALID, response.result.error_msg
    assert {name: str(r.out_path) for name, r in response.result.realised_outputs().items()} == {"out": added.strip()}
    assert built is None
