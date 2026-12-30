"""A rule gives a plugin to real builds of a stock ``nix``: ``docs/design/build-terms.md``."""

from __future__ import annotations

import contextlib
import json
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import ExtraPluginSpec, PythonPluginSpec, ScheduleMode
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.reach import RouteSource
from pynixd.routes import Rule
from pynixd.serde import BuildResultStatus
from pynixd.store import local_store_for
from pynixd.store.base import get_current_system
from pynixd.store.probe import probe_request
from pynixd.terms import Terms
from pynixd.unvouched import UnvouchedPaths
from pynixd_store.signing import SecretKey
from pynixd_store.store_path import StorePath
from tests._conftest.derivation_plugin import VARIABLE
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional._delta import client
from tests.functional.test_rule_limits_here import ByName, _keep_store_dirs as _keep_store_dirs

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

ADDS = {"sandbox": {"plugins": ["marking"]}}
EXPR = """{ name, extra ? "{}" }: derivation ({
  inherit name; system = builtins.currentSystem; builder = "/bin/sh";
  outputs = [ "out" "dev" ];
  args = [ "-c" "echo dev > $dev; echo \\${VARIABLE:-unset} > $out" ];
} // builtins.fromJSON extra)""".replace("VARIABLE", VARIABLE)


@contextlib.asynccontextmanager
async def _pynixd(
    tmp_path: Path,
    rule: object,
    *,
    sandbox: str = "true",
    signs: bool | None = None,
    mode: ScheduleMode = ScheduleMode.auto,
    **places: Any,
) -> AsyncIterator[Server]:
    key = tmp_path / "key"
    if not key.exists():
        key.write_text(SecretKey.generate("here").to_string())
    hook = tmp_path / "hook"
    hook.write_text(f'#!/bin/sh\necho "$OUT_PATHS" >> {tmp_path}/hooked\n')
    hook.chmod(0o755)
    config = for_test_store(substituters=(), experimental_features=("ca-derivations",))
    # Else no rule is asked: the guest's `nix.conf` need not trust the user of the tests.
    config.trusted_users = ["*"]
    config.sandbox = sandbox
    config.secret_key_files = [str(key)]
    config.post_build_hook = str(hook)
    spec = make_test_spec(
        store_id="local",
        store_path=tmp_path / "local",
        nix_config=config,
        managed=True,
        derivation_plugins=[
            PythonPluginSpec(kind="python", factory="tests._conftest.derivation_plugin:make"),
            ExtraPluginSpec(kind="extra", name="flags", env={"FLAGS": "-O1"}),
            ExtraPluginSpec(kind="extra", name="level", env={"LEVEL": "9"}),
            ExtraPluginSpec(kind="extra", name="same", env={VARIABLE: "mine"}),
        ],
        **places,
    )
    server = Server(
        stores={StoreId("local"): local_store_for(spec)},
        unix_path=tmp_path / "s",
        ssh_port=None,
        http_port=None,
        schedule_mode=mode,
    )
    async with server:
        if signs is not None:
            server.ctx.settings.rules.sign_plugin_outputs = signs
        server.ctx.rule_plugin = ByName()
        server.ctx.host_rules = (Rule("/plugins.nix", json.dumps(rule), RouteSource.HOST),)
        yield server


async def _build(
    tmp_path: Path, name: str, *, extra: object = None, url: str | None = None, env: dict[str, str] | None = None
) -> tuple[int, str, str]:
    """The code, the output's path and the errors of one `nix build`."""
    url = url or f"unix://{tmp_path}/s?root={tmp_path}/local"
    command = [
        NIX_BIN,
        "build",
        "--store",
        url,
        "--impure",
        "--no-link",
        "--json",
        "--expr",
        EXPR,
        "--argstr",
        "name",
        name,
    ]
    code, out, err, _ = await run_subproc(
        [*command, "--argstr", "extra", json.dumps(extra or {})],
        expected_retcode=None,
        env=env,
        nix_config={"extra-experimental-features": "nix-command ca-derivations", "substituters": ""},
    )
    return code, json.loads(out)[0]["outputs"]["out"] if code == 0 else "", err


async def _state(server: Server, tmp_path: Path, path: str) -> tuple[str, bool, bool, bool]:
    """What the output holds, and whether it is signed, was given to the hook, and is in the rows."""
    text = (await anyio.Path(tmp_path, "local", path.lstrip("/")).read_text()).strip()
    info = await server.ctx.local_store.query_path_info(StorePath(path))
    assert info is not None
    hooked = anyio.Path(tmp_path, "hooked")
    gave = path in (await hooked.read_text()).split() if await hooked.exists() else False
    rows = await UnvouchedPaths(server.ctx.local_store).among([StorePath(path)])
    return text, bool(info.info.sigs), gave, bool(rows)


async def test_several_extra_plugins_go_beside_another_one(tmp_path: Path) -> None:
    says = {"args": ["-c", f"echo dev > $dev; echo ${VARIABLE}:$FLAGS:$LEVEL > $out"]}
    rule = {"sandbox": {"plugins": ["marking", "extra-flags", "extra-level"]}}
    both = {"sandbox": {"plugins": ["marking", "extra-same"]}}
    async with _pynixd(tmp_path, {"all": rule, "taken": rule, "both": both}) as server:
        code, path, err = await _build(tmp_path, "all", extra=says)
        assert code == 0, err
        assert await _state(server, tmp_path, path) == ("set:-O1:9", True, True, False)

        code, _, err = await _build(tmp_path, "taken", extra=says | {"FLAGS": "-O3"})
        assert code != 0
        assert "the plugin extra-flags failed: it sets the variable 'FLAGS', and the build has it already" in err

        code, _, err = await _build(tmp_path, "both")
        assert code != 0
        assert f"another plugin of this build adds the variable '{VARIABLE}' too" in err


CONTENT_ADDRESSED = {"__contentAddressed": True, "outputHashMode": "recursive", "outputHashAlgo": "sha256"}


async def test_an_output_with_no_path_before_the_build_can_have_a_plugin_when_pynixd_signs(tmp_path: Path) -> None:
    async with _pynixd(tmp_path, {"marked": ADDS}) as server:
        code, path, err = await _build(tmp_path, "marked", extra=CONTENT_ADDRESSED)
        assert code == 0, err
        text, _signed, hooked, unvouched = await _state(server, tmp_path, path)
        assert (text, hooked, unvouched) == ("set", True, False)


async def test_with_the_setting_off_an_output_stays_unsigned_until_a_plain_build(tmp_path: Path) -> None:
    async with _pynixd(tmp_path, {"marked": ADDS}, signs=False) as server:
        code, marked, err = await _build(tmp_path, "marked")
        assert code == 0, err
        code, plain, err = await _build(tmp_path, "plain")
        assert code == 0, err

        assert await _state(server, tmp_path, marked) == ("set", False, False, True)
        assert await _state(server, tmp_path, plain) == ("unset", True, True, False)

        server.ctx.host_rules = ()
        code, again, err = await _build(tmp_path, "marked")
        assert (code, again) == (0, marked), err
        assert await _state(server, tmp_path, marked) == ("set", False, False, True), "nothing was built"

        [dev] = [f"/nix/store/{path.name}" for path in (tmp_path / "local/nix/store").glob("*-marked-dev")]
        await run_subproc([NIX_BIN, "store", "delete", "--store", f"unix://{tmp_path}/s?root={tmp_path}/local", marked])
        code, again, err = await _build(tmp_path, "marked")
        assert (code, again) == (0, marked), err
        assert await _state(server, tmp_path, marked) == ("unset", True, True, False)
        assert await _state(server, tmp_path, dev) == ("dev", False, False, True), (
            "it was there, so nobody built it again"
        )


@pytest.mark.parametrize(
    ("rule", "extra", "says"),
    [
        ({"sandbox": {"plugins": ["mraking"]}}, {}, "no builder and no pool has the plugin 'mraking'"),
        (
            ADDS,
            CONTENT_ADDRESSED,
            "needs outputs with paths known before the build",
        ),
    ],
)
async def test_a_build_that_can_have_no_plugin_fails(tmp_path: Path, rule: object, extra: object, says: str) -> None:
    async with _pynixd(tmp_path, {"marked": rule}, signs=False):
        code, _, err = await _build(tmp_path, "marked", extra=extra)
    assert code != 0
    assert says in err


async def test_a_build_outside_the_sandbox_gets_no_plugin(tmp_path: Path) -> None:
    """In a store at its own path: one that lies elsewhere always has the sandbox."""
    places: dict[str, Any] = {
        "store_dir": tmp_path / "store",
        "state_dir": tmp_path / "var/nix",
        "log_dir": tmp_path / "var/log/nix",
    }
    env = {
        "NIX_STORE_DIR": str(places["store_dir"]),
        "NIX_STATE_DIR": str(tmp_path / "c"),
        "NIX_LOG_DIR": str(tmp_path / "l"),
    }
    async with _pynixd(tmp_path, {"marked": ADDS}, sandbox="relaxed", **places):
        url = f"unix://{tmp_path}/s"
        said = {}
        for name in ("plain", "marked"):
            said[name] = await _build(tmp_path, name, url=url, env=env, extra={"__noChroot": True})
    assert said["plain"][0] == 0, said["plain"][2]
    assert said["marked"][0] != 0
    assert "a rule cannot give it the plugin 'marking'" in said["marked"][2]


# A machine of a pool serves the instance in front in the mode `proxy` (`JoinSettings.schedule_mode`).
@pytest.mark.parametrize("mode", [ScheduleMode.auto, ScheduleMode.proxy])
@pytest.mark.parametrize("unsigned", [False, True])
async def test_a_builder_takes_the_plugin_from_the_terms_on_the_wire(
    tmp_path: Path, unsigned: bool, mode: ScheduleMode
) -> None:
    """Its own settings do not decide who signs: the instance in front does."""
    plain = probe_request("wired", get_current_system(), "", ["-c", f"echo ${{{VARIABLE}:-unset}} > $out"])
    asked = BuildWithTermsRequest(
        drv_path=plain.drv_path,
        derivation=plain.derivation,
        build_mode=plain.build_mode,
        terms=Terms(plugins=("marking",), unsigned=unsigned).to_text(),
    )
    async with _pynixd(tmp_path, {}, mode=mode) as server, client(tmp_path / "s", tmp_path / "local") as peer:
        assert any(name.endswith(":pynixd-rule-plugins") for name in peer.features)
        async with peer.build_conn() as conn:
            answer = await conn.call(asked)
        assert answer.result.status == BuildResultStatus.BUILT, answer.result.error_msg
        out = plain.derivation.outputs["out"].path
        assert await _state(server, tmp_path, out) == ("set", not unsigned, not unsigned, unsigned)
