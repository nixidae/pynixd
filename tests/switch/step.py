"""One step of tests.switch: switch the machine, then check it is in its mode.

`vms.phase` names the step, and the settings say where it goes and what the
machine is after it. A switch that exits 0 proves nothing about sockets:
switch-to-configuration does not restart a changed `.socket` unit
(switch-to-configuration-ng `main.rs`, "FIXME: do something?"), so each
check asks the machine who holds what.
"""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING, Literal, NotRequired, TypedDict

from daemon_helpers import as_tester, attempt, instantiate, socket_holders, store_path
from vivarium_runner import Machine, Machines

if TYPE_CHECKING:
    from collections.abc import Mapping

DEFAULT = "/nix/var/nix/daemon-socket/socket"
UPSTREAM = "/nix/var/nix/daemon-socket/upstream"
BESIDE = "/run/pynixd/pynixd.sock"
FALLBACK = "fallback"
"""A step's `to` for the specialisation of `replace` with nix-daemon alone (`services.pynixd.fallback`)."""
FALLBACK_NAME = "nix-daemon"
RELAY_UNITS = ("nix-daemon-upstream.socket", "nix-daemon-upstream.service")
FALLBACK_UNITS = ("nix-daemon-fallback.socket", "nix-daemon-fallback.service")
"""Beside a pynixd that manages the store, for an operator to start (`emergency.py`)."""
PYNIXD_HOLDS_DEFAULT = frozenset({"replace", "relay"})
"""``replace``: pynixd manages the store, with no nix-daemon. ``relay``: the same mode with ``managed = false``."""
DEFERRED_RESTART = "restarting pynixd.service instead"
"""What ``pynixd handover`` prints when it falls back to a restart (``restart_instead``)."""


class Step(TypedDict):
    """One entry of the spec's `steps`: the switch target, or `False` for the booted system."""

    name: str
    mode: str
    to: str | Literal[False]
    nix: NotRequired[str]


async def probes(vm: Machine) -> list[str]:
    """The outputs of probe builds: `<hash>-probe-system-<system>` and `-probe-feature-<feature>`."""
    return [path.rpartition("/")[2] for path in await vm.files.find("/nix/store", "*-probe-*", depth=1)]


def is_pynixd(names: str) -> bool:
    return "pynixd" in names or "python" in names


async def _restarted(vm: Machine, before: str) -> str | None:
    info = await vm.units.info("pynixd.service")
    moved = info["MainPID"] not in ("0", before) and info["ActiveState"] == "active"
    return info["MainPID"] if moved else None


async def _unit_is(vm: Machine, unit: str, load: str) -> str:
    """What is wrong when *unit* runs, or its ``LoadState`` is not *load*; empty for nothing."""
    loaded = (await vm.succeed(f"systemctl show --property LoadState --value {unit}")).stdout.strip()
    state = await vm.units.state(unit)
    return "" if (loaded, state) == (load, "inactive") else f"{unit} is {loaded} and {state}, not {load} and inactive"


async def build(vm: Machine, settings: Mapping[str, str], job: str, store: str | None = None) -> str:
    drv = await instantiate(vm, settings, job)
    where = f" --store {shlex.quote(store)}" if store else ""
    return store_path(await as_tester(vm, f"nix-store{where} --realise {drv}"))


async def test(vms: Machines) -> None:
    vm = vms.machine
    settings = vms.settings
    name = vms.phase or ""
    steps: list[Step] = settings["steps"]
    step = next(each for each in steps if each["name"] == name)
    mode = step["mode"]
    problems: list[str] = []
    probes_before = set(await probes(vm))
    pid_before = (await vm.units.info("pynixd.service"))["MainPID"]
    refusals_before = len(await vm.units.messages(pattern=DEFERRED_RESTART))

    if mode == "replace":
        # As NixOS mounts it, which a vivarium guest does not: pynixd must remount it for itself.
        await vm.succeed("findmnt --noheadings --options ro /nix/store || mount --bind -o ro /nix/store /nix/store")
        if (await vm.execute("touch /nix/store/.writable")).returncode == 0:
            problems.append("root can write /nix/store, so the step proves no remount")

    if step["to"] is False:
        await vm.units.wait("multi-user.target")
    elif step["to"] == FALLBACK:
        # As an operator would with a broken pynixd: no build, and the boot entry stays.
        target = await vm.files.resolve(f"/run/current-system/specialisation/{FALLBACK_NAME}")
        done = await vm.switch_to(target, "test", check=False)
        print(f"[test] switch to the fallback {target}: exit {done.returncode}")
        if done.returncode != 0:
            problems.append(f"switch-to-configuration exited {done.returncode}:\n{done.stdout}\n{done.stderr}")
    else:
        done = await vm.switch_to(step["to"], check=False)
        print(f"[test] switch to {step['to'] or 'the booted system'}: exit {done.returncode}")
        if done.returncode != 0:
            problems.append(f"switch-to-configuration exited {done.returncode}:\n{done.stdout}\n{done.stderr}")

    # A refused hand-over restarts pynixd from a timer after the reload (nixidae/nixidae#1525), so the restart may
    # still be ahead here, with no job queued yet, and the old pynixd serves on with the old settings. On beside to
    # replace the switch meanwhile starts the new pynixd.socket, which systemd refuses while the old pynixd runs, and
    # the restart then starts it (nixidae/nixidae#2126).
    if len(await vm.units.messages(pattern=DEFERRED_RESTART)) > refusals_before:
        await vm.until("the deferred restart of pynixd", lambda: _restarted(vm, pid_before), 120)
    await vm.units.wait_no_jobs(timeout=120)
    if failed := await vm.units.failed():
        problems.append(f"failed units: {', '.join(failed)}")

    default = await socket_holders(vm, DEFAULT)
    upstream = await socket_holders(vm, UPSTREAM)
    print(f"[test] {DEFAULT}: {default or 'nobody'}")
    print(f"[test] {UPSTREAM}: {upstream or 'nobody'}")
    if mode in PYNIXD_HOLDS_DEFAULT:
        if not is_pynixd(default):
            problems.append(f"pynixd does not hold {DEFAULT}: {default!r}")
    elif "systemd" not in default:
        problems.append(f"nix-daemon.socket does not hold {DEFAULT}: {default!r}")
    if mode == "relay":
        if "systemd" not in upstream:
            problems.append(f"nix-daemon.socket is not on {UPSTREAM}: {upstream!r}")
    else:
        if upstream:
            problems.append(f"something still listens on {UPSTREAM}: {upstream!r}")
        # Gone, and not idle: a client that a socket still waits for would start a second writer.
        problems += [await _unit_is(vm, unit, "not-found") for unit in RELAY_UNITS]
        if mode == "replace" and (daemons := await vm.proc.count("nix-daemon")):
            problems.append(f"{daemons} nix-daemon processes run beside a pynixd that manages the store")

    # Installed for an operator, and started by nobody.
    problems += [await _unit_is(vm, unit, "loaded" if mode == "replace" else "not-found") for unit in FALLBACK_UNITS]
    problems = [problem for problem in problems if problem]

    if nix := step.get("nix"):
        # The daemon that answered the build above, not the one configured.
        program = await vm.proc.program(await vm.units.main_pid("nix-daemon-upstream.service"))
        running = (await vm.succeed(f"{program} --version")).stdout
        if nix not in running:
            problems.append(f"nix-daemon-upstream runs {running.strip()!r}, not {nix}")
        else:
            print(f"[test] nix-daemon-upstream runs {running.strip()}")

    pynixd = await vm.units.state("pynixd.service")
    want = "inactive" if mode == "stock" else "active"
    if pynixd != want:
        problems.append(f"pynixd.service is {pynixd}, not {want}")

    if mode == "beside":
        beside = await socket_holders(vm, BESIDE)
        if not is_pynixd(beside):
            problems.append(f"pynixd does not hold {BESIDE}: {beside!r}")

    # A user's build through the default socket, whoever holds it. Root
    # would open the store directly and reach no daemon at all.
    try:
        built = await build(vm, settings, name)
        print(f"[test] tester built {built}")
        vms.shared.setdefault("built", []).append((name, mode, built))
        if mode == "beside":
            out = await build(vm, settings, f"{name}-beside", f"unix://{BESIDE}")
            print(f"[test] tester built {out} through {BESIDE}")
    except Exception as error:
        problems.append(f"a user's build failed: {error}")

    # The machine's own daemon is described by its nix.conf: probe builds
    # before READY=1 wait for build slots on a busy machine (#58). A
    # pynixd that manages the store proves its own sandbox with them (nixidae/nixidae#1541).
    # pynixd's journal holds warnings only.
    new_probes = sorted(set(await probes(vm)) - probes_before)
    if new_probes and mode != "replace":
        problems.append(f"pynixd probed the machine's own daemon with {len(new_probes)} builds: {new_probes[:3]}")

    # Whoever serves the store now reads what each earlier mode built, and its files are intact.
    for earlier, by, path in vms.shared.get("built", []):
        if by == mode or earlier == name:
            continue
        # As tester, so the daemon of this mode answers; root would open the store itself.
        invalid, why = await attempt(vm, f"nix-store --check-validity {path}")
        intact = await vm.execute(f"nix-store --verify-path {path}")
        if invalid or intact.returncode:
            problems.append(
                f"{path}, built in {earlier} ({by}), is not valid and intact in {mode}: {why}{intact.stderr}"
            )
    print(f"[test] {mode} reads every path the other modes built")

    # A client that comes while pynixd is down waits for it rather than
    # failing: the socket stays bound and starts pynixd (#59).
    if mode in PYNIXD_HOLDS_DEFAULT and not problems:
        await vm.units.stop("pynixd.service", wait=120)
        try:
            out = await build(vm, settings, f"{name}-early")
            print(f"[test] with pynixd.service stopped, tester built {out}")
        except Exception as error:
            problems.append(f"a build while pynixd was stopped failed: {error}")
        state = await vm.units.state("pynixd.service")
        if state != "active":
            problems.append(f"the socket did not start pynixd.service: {state}")

    if problems:
        journal = (
            await vm.succeed(
                "journalctl --no-pager -n 60 -u pynixd.service -u pynixd.socket -u nix-daemon.socket"
                " -u nix-daemon.service -u nix-daemon-upstream.socket -u nix-daemon-upstream.service"
            )
        ).stdout
        raise AssertionError(f"{name}:\n- " + "\n- ".join(problems) + f"\n\n{journal}")
