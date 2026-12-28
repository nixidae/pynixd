"""`enforce_sandbox`: what a client's settings change for a build, and what the setting refuses. nixidae/nixidae#2314.

`tests/functional/test_enforce_sandbox.py` runs the builds.
"""

from __future__ import annotations

import base64
import json
from dataclasses import fields
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from pydantic import ValidationError

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec, LocalSocketStoreSpec, PynixdSettings
from pynixd.goals.engine import GoalEngine
from pynixd.serde.auth import Role
from pynixd.session_builders import SessionBuilderError
from pynixd.store import local_store_for
from pynixd.store.sandbox_builder import ENFORCED_MAY_SET, _differs, build_settings
from pynixd_store.builder.local import _enforcement_refusal
from pynixd_store.builder.settings import BuildSettings, enforcement_error
from tests._conftest.client_options import set_options
from tests._conftest.config import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

SYSTEM = "x86_64-linux"
CONFIG: dict[str, Any] = {
    "system": {"value": SYSTEM},
    "sandbox": {"value": True},
    # Its default is whether pynixd runs as root.
    "require-drop-supplementary-groups": {"value": True},
    "sandbox-paths": {"value": {"/bin/sh": {"source": "/nix/store/x-busybox", "optional": False}}},
    "experimental-features": {"value": ["external-builders", "configurable-impure-env"]},
}

# A value that a client could send for each setting a build reads and `ENFORCED_MAY_SET` leaves out. The wall is
# whatever stands between the build and the machine, a program that pynixd runs or a file that it reads included.
CLOSED = {
    "allow-new-privileges": "true",
    "allowed-impure-host-deps": "/",
    "auto-optimise-store": "true",
    "build-dir": "/etc",
    "build-hook": "/evil",
    "connect-timeout": "1",
    "darwin-log-sandbox-violations": "true",
    "external-builders": '[{"systems": ["x86_64-linux"], "program": "/evil", "args": []}]',
    "extra-impure-env": "A=b",
    "extra-platforms": "riscv64-linux",
    "extra-sandbox-paths": "/etc",
    "filter-syscalls": "false",
    "fsync-store-paths": "true",
    "hashed-mirrors": "https://evil.example",
    "impure-env": "A=b",
    "netrc-file": "/etc/shadow",
    "post-build-hook": "/evil",
    "require-drop-supplementary-groups": "false",
    "sandbox": "false",
    "sandbox-build-dir": "/etc",
    "sandbox-dev-shm-size": "100%",
    "sandbox-paths": "/etc",
    "secret-key-files": "/etc/shadow",
    "ssl-cert-file": "/evil",
    "system": "riscv64-linux",
}


def _settings(overrides: dict[str, str], *, enforce: bool) -> BuildSettings:
    return build_settings(CONFIG, set_options(overrides=overrides), enforce_sandbox=enforce)


def _changed(overrides: dict[str, str], *, enforce: bool) -> set[str]:
    """The fields that *overrides* change, `session` aside: it repeats the overrides themselves."""
    before, after = _settings({}, enforce=enforce), _settings(overrides, enforce=enforce)
    return {f.name for f in fields(BuildSettings) if getattr(before, f.name) != getattr(after, f.name)} - {"session"}


@pytest.mark.parametrize("name", sorted(CLOSED))
def test_a_client_does_not_change_a_setting_that_is_not_open(name: str) -> None:
    overrides = {name: CLOSED[name]}
    assert _settings(overrides, enforce=True) == _settings({}, enforce=True)
    # The control: without the setting the same client changes it.
    assert _changed(overrides, enforce=False), f"{name} changes nothing, so this case proves nothing"


def test_a_diff_hook_is_two_settings_and_neither_is_open() -> None:
    overrides = {"run-diff-hook": "true", "diff-hook": "/evil"}
    assert _settings(overrides, enforce=True).diff_hook == ""
    assert _settings(overrides, enforce=False).diff_hook == "/evil"


def test_what_a_hook_reads_of_the_session_holds_no_closed_setting() -> None:
    """`NIX_CONFIG` of the post-build hook is the store's settings under `session`."""
    session = dict(_settings(CLOSED | {"timeout": "7"}, enforce=True).session)
    assert session.keys() <= ENFORCED_MAY_SET
    assert session["timeout"] == "7"


@pytest.mark.parametrize(
    ("name", "value", "field"),
    [
        ("timeout", "7", "timeout"),
        ("build-timeout", "7", "timeout"),
        ("log-lines", "3", "log_lines"),
        ("max-build-log-size", "9", "max_build_log_size"),
        ("build-max-log-size", "9", "max_build_log_size"),
        ("keep-build-log", "false", "keep_build_log"),
        ("build-keep-log", "false", "keep_build_log"),
    ],
)
def test_a_client_still_sets_its_limits(name: str, value: str, field: str) -> None:
    assert _changed({name: value}, enforce=True) == {field}


@pytest.mark.parametrize(
    ("name", "value", "differs"),
    [
        ("sandbox", "true", False),
        ("sandbox", "relaxed", True),
        ("sandbox-paths", "/bin/sh=/nix/store/x-busybox", False),
        ("sandbox-paths", "/bin/sh=/nix/store/x-busybox /etc", True),
        ("extra-sandbox-paths", "/etc", True),
        ("extra-sandbox-paths", "", False),
        ("post-build-hook", "", False),
        ("post-build-hook", "/evil", True),
    ],
)
def test_a_client_hears_of_a_value_that_is_not_the_store_s(name: str, value: str, differs: bool) -> None:
    assert _differs(CONFIG, set_options(overrides={name: value}), name) is differs


def test_the_header_s_settings_stay_the_client_s() -> None:
    options = set_options(build_cores=3, max_silent_time=11, max_build_jobs=5)
    settings = build_settings(CONFIG, options, enforce_sandbox=True)
    assert (settings.build_cores, settings.max_silent_time, settings.max_jobs) == (3, 11, 5)


@pytest.mark.parametrize(
    ("env", "use_sandbox", "external", "reason"),
    [
        ({"__noChroot": "1"}, True, False, "__noChroot"),
        ({}, False, False, "outside the sandbox"),
        ({}, True, True, "external builder"),
        ({}, True, False, None),
    ],
)
def test_a_build_outside_the_sandbox_ends_here_whatever_led_to_it(
    env: dict[str, str], use_sandbox: bool, external: bool, reason: str | None
) -> None:
    drv = BasicDerivation(outputs={}, input_srcs=set(), platform=SYSTEM, builder="/bin/sh", args=[], env=env)
    path: Any = "/nix/store/x-a.drv"
    refused = _enforcement_refusal(path, drv, _settings({}, enforce=True), use_sandbox=use_sandbox, external=external)
    assert refused is None if reason is None else refused is not None and reason in refused
    assert refused is None or "enforce_sandbox" in refused
    open_store = _settings({}, enforce=False)
    assert _enforcement_refusal(path, drv, open_store, use_sandbox=use_sandbox, external=external) is None


@pytest.mark.parametrize(
    ("config", "reason"),
    [
        ({}, None),
        ({"sandbox": {"value": True}}, None),
        ({"sandbox": {"value": "true"}, "external-builders": {"value": []}}, None),
        ({"sandbox": {"value": False}}, "sandbox = false"),
        ({"sandbox": {"value": "false"}}, "sandbox = false"),
        ({"sandbox": {"value": "relaxed"}}, "sandbox = relaxed"),
        ({"external-builders": {"value": [{"systems": [], "program": "/p", "args": []}]}}, "external-builders"),
    ],
)
def test_the_store_s_own_nix_settings_must_agree(config: dict[str, Any], reason: str | None) -> None:
    error = enforcement_error(config)
    assert error is None if reason is None else error is not None and reason in error


def _spec(**given: Any) -> LocalSocketStoreSpec:
    return LocalSocketStoreSpec.model_validate({"store_id": "local", "enforce_sandbox": True, **given})


@pytest.mark.parametrize("nix_config", [{"sandbox": "false"}, {"sandbox": "relaxed"}, {"external-builders": "[{}]"}])
def test_the_settings_file_that_contradicts_itself_is_refused(nix_config: dict[str, str]) -> None:
    with pytest.raises(ValidationError, match="enforce_sandbox"):
        _spec(managed=True, nix_config=nix_config)
    assert _spec(managed=True, nix_config={"sandbox": "true"}).enforce_sandbox


def test_a_relay_does_not_take_it() -> None:
    """A Nix daemon builds for a relay, and it takes a trusted client's `sandbox = false`."""
    with pytest.raises(ValidationError, match="enforce_sandbox needs a store pynixd serves"):
        _spec(managed=False)


@pytest.mark.parametrize("in_bucket", [False, True], ids=["disk", "bucket"])
async def test_the_rule_of_each_kind_of_store_reaches_the_other_machines(tmp_path: Path, *, in_bucket: bool) -> None:
    """A bucket store builds nothing itself and has no sandbox; its setting holds for the builders of a client and
    for the machines of a pool too."""
    key = tmp_path / "key"
    key.write_text("cache-1:" + base64.b64encode(bytes(64)).decode())
    bucket = LocalBinaryCacheSpec(path=tmp_path / "cache", secret_key=key) if in_bucket else None
    spec = make_test_spec(
        store_path=tmp_path / "local", no_probe=True, managed=True, bucket=bucket, enforce_sandbox=True
    )
    server = Server(
        stores={StoreId("local"): local_store_for(spec)},
        unix_path=tmp_path / "pynixd.sock",
        ssh_port=None,
        http_port=None,
        provisioning={"pools": [{"name": "spot", "template": "t", "systems": [SYSTEM]}]},
    )
    assert (server.ctx.local_store.sandbox_builder is None) is in_bucket
    if server.ctx.session_builders is None:
        pytest.fail("the server takes no builders of a client")
    with pytest.raises(SessionBuilderError, match="enforce_sandbox"):
        await server.ctx.session_builders.stores_for("ssh-ng://127.0.0.1 - - 1 1")
    # The start opens it, and the provisioner only keeps it.
    server.ctx.instance_state = cast("Any", SimpleNamespace(provisioned=None))
    provisioner = server._provisioner("ssh-ed25519 AAAA controller")
    assert provisioner is not None
    for provider in provisioner._providers.values():
        await provider.close()
    assert provisioner._enforce_sandbox


@pytest.mark.parametrize("role", [Role.USER, Role.ADMIN])
@pytest.mark.parametrize(
    ("env", "leaves"),
    [
        ({"__noChroot": "1"}, True),
        ({"__json": json.dumps({"__noChroot": True})}, True),
        ({"__noChroot": ""}, False),
        ({}, False),
    ],
    ids=["plain", "structured", "off", "unset"],
)
@pytest.mark.parametrize("enforce", [False, True], ids=["open", "enforced"])
def test_a_request_is_refused_before_a_machine_is_chosen(
    env: dict[str, str], role: Role, *, leaves: bool, enforce: bool
) -> None:
    """The store has no sandbox of its own, as a bucket store."""
    ctx: Any = SimpleNamespace(
        local_store=SimpleNamespace(enforce_sandbox=enforce, sandbox_builder=None), settings=PynixdSettings()
    )
    drv = BasicDerivation(outputs={}, input_srcs=set(), platform=SYSTEM, builder="/bin/sh", args=[], env=env)
    refused = GoalEngine(ctx, role).refusal("/nix/store/x-a.drv", drv)
    assert (refused is not None) is (leaves and enforce)
    assert refused is None or "enforce_sandbox" in refused
