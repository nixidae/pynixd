"""What the provisioning phases share: vivarium's cloud API, the provisioner's table, a build only the pool takes."""

from __future__ import annotations

import json
import re
import shlex
from typing import TYPE_CHECKING, Any

import anyio
from daemon_helpers import as_tester, restart_and_wait, store_path

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from vivarium_runner import Machine

POOL_TAG = "pynixd-pool"
RELAY_DB = "/var/lib/pynixd/instance.sqlite"
STORE_DB = "/nix/var/nix/db/db.sqlite"
TABLE = "PynixdProvisionedInstance"
API = "curl --silent --show-error --unix-socket /run/vivarium/cloud.sock --write-out '\\n%{http_code}'"


async def call(vm: Machine, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
    data = "" if body is None else f" --header 'Content-Type: application/json' --data {shlex.quote(json.dumps(body))}"
    out = (await vm.succeed(f"{API} --request {method}{data} http://cloud{path}")).stdout
    text, _, status = out.rpartition("\n")
    return int(status), json.loads(text)


async def pool_instances(vm: Machine) -> list[dict[str, Any]]:
    _, listed = await call(vm, "GET", f"/v1/instances?tag:{POOL_TAG}=big")
    return list(listed["instances"])


async def records_db(vm: Machine) -> str:
    """The database of the provisioner's rows: pynixd's own file beside a relay, else the store's. Not `sqlite3` on
    each: it makes a file that is not there."""
    return RELAY_DB if await exists(vm, RELAY_DB) else STORE_DB


async def rows(vm: Machine) -> list[dict[str, Any]]:
    """The provisioner's rows, oldest first."""
    out = (
        await vm.succeed(
            f"sqlite3 -json {await records_db(vm)} 'SELECT id, state, storeId, endReason, launchedAtMs, registeredAtMs FROM {TABLE} ORDER BY launchedAtMs, id'"
        )
    ).stdout
    return list(json.loads(out or "[]"))


async def pynixd_config(vm: Machine) -> dict[str, Any]:
    """The settings the controller's guest was built with, whatever a phase set since."""
    return dict(json.loads(await vm.files.read_text("/etc/pynixd/pynixd.json")))


async def restart_with(vm: Machine, config: Mapping[str, Any]) -> None:
    """Restart the controller's pynixd with *config*."""
    await vm.succeed("mkdir -p /run/phase-config /run/systemd/system/pynixd.service.d")
    await vm.files.write_text("/run/phase-config/pynixd.json", json.dumps(config))
    await vm.files.write_text(
        "/run/systemd/system/pynixd.service.d/phase-config.conf",
        "[Service]\nEnvironment=PYNIXD_CONFIG=/run/phase-config/pynixd.json\n",
    )
    await vm.units.daemon_reload()
    await restart_and_wait(vm)


async def installer_digests(vm: Machine, url: str) -> tuple[str, str]:
    """The SHA-256 of the installer that the ``file://`` *url* names, and another one."""
    said = (await vm.succeed(f"sha256sum {shlex.quote(url.removeprefix('file://'))}")).stdout
    right = said.split()[0]
    return right, right[1:] + ("1" if right[0] == "0" else "0")


async def exists(vm: Machine, path: str) -> bool:
    return await vm.files.exists(path)


def nix_string(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def feature_expression(
    settings: Mapping[str, str], name: str, script: str, feature: str | None = None, extra: str = ""
) -> str:
    """The Nix expression of `feature_drv`. *feature* holds names with a space between them, none when it is empty;
    *extra* holds more attributes."""
    wanted = settings["feature"] if feature is None else feature
    return (
        f'let bb = builtins.storePath "{settings["busybox"]}"; in derivation {{'
        f" name = {nix_string(name)};"
        f' system = "{settings["system"]}";'
        ' builder = "${bb}/bin/sh";'
        f' args = [ "-c" {nix_string(script)} ];'
        f" requiredSystemFeatures = [ {' '.join(nix_string(one) for one in wanted.split())} ];"
        f" {extra} }}"
    )


async def feature_drv(
    vm: Machine, settings: Mapping[str, str], name: str, script: str, feature: str | None = None, extra: str = ""
) -> tuple[str, str]:
    """A derivation only a store with *feature* builds, the pool's by default: its `.drv` and its output.
    `${bb}` is busybox."""
    expression = feature_expression(settings, name, script, feature, extra)
    drv = store_path(await as_tester(vm, f"nix-instantiate --expr {shlex.quote(expression)}"))
    out = (await vm.succeed(f"nix-store -q --outputs {drv}")).stdout.strip()
    return drv, out


async def until(check: Callable[[], Awaitable[bool]], timeout: float) -> None:
    """Until *check* holds, asking each second: a guest's state sends no notification."""
    with anyio.fail_after(timeout):
        while not await check():
            await anyio.sleep(1)


async def logged(vm: Machine, event: str, timeout: float) -> str:
    """The first pynixd journal line that names *event*; only warnings and errors reach the journal."""
    return await vm.units.wait_message("pynixd", re.escape(event), timeout=timeout)


async def stdenv_drv(vm: Machine, settings: Mapping[str, str], note: str) -> tuple[str, str]:
    """stdenv's own builder, `genericBuild`, with `passAsFile`: its setup chmods the `.attr-*` file
    (nixidae/nixidae#1416). Only a store with the pool's feature builds it. Its `.drv` and its output."""
    expression = (
        "derivation {"
        ' name = "pynixd-cloud-check";'
        f' system = "{settings["system"]}";'
        f' stdenv = builtins.storePath "{settings["stdenv"]}";'
        f' builder = "${{builtins.storePath "{settings["bash"]}"}}/bin/bash";'
        ' args = [ "-e" "-c" "source $stdenv/setup; genericBuild" ];'
        f" note = {nix_string(note)};"
        ' passAsFile = [ "note" ];'
        ' buildCommand = "cat $notePath > $out";'
        f' requiredSystemFeatures = [ "{settings["feature"]}" ];'
        " }"
    )
    drv = store_path(await as_tester(vm, f"nix-instantiate --expr {shlex.quote(expression)}"))
    return drv, (await vm.succeed(f"nix-store -q --outputs {drv}")).stdout.strip()
