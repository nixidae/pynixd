"""Install pynixd as the Nix daemon of a machine that has no Nix: nixidae/nixidae#1365.

The tarball holds the store paths at `nix/store/...` and this program at
`nix/.pynixd/install`, so `tar -x -C /` puts the store in place. This program
registers those paths, makes the default profile, writes the configuration and
starts pynixd under systemd, or under launchd on darwin. pynixd then owns the
store: no nix-daemon runs.

On darwin, /nix must exist before the tarball unpacks: the root volume is read
only, so /nix is an APFS volume that `synthetic.conf` names. The caller makes
it, because this program is inside the tarball.
"""

from __future__ import annotations

import argparse
import contextlib
import grp
import json
import os
import pwd
import shutil
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from pynixd.provisioning.ticket import JoinTicket, SealError, ticket_key, unseal

ROOT: Final = Path("/nix/.pynixd")
DAEMON_SOCKET: Final = Path("/nix/var/nix/daemon-socket/socket")
PROFILE: Final = Path("/nix/var/nix/profiles/default")
GC_ROOT: Final = Path("/nix/var/nix/gcroots/pynixd")
"""Holds what the profile does not: the units, this program and its helpers."""
NIX_CONF: Final = Path("/etc/nix/nix.conf")
PYNIXD_CONF: Final = Path("/etc/pynixd/pynixd.json")
GHA_CACHE_CREDENTIALS: Final = Path("/etc/pynixd/gha-cache.json")
"""Not under `/run/pynixd`: the unit's `RuntimeDirectory`, which systemd empties when pynixd stops."""
UNIT_DIR: Final = Path("/etc/systemd/system")
JOIN_TICKET: Final = Path("/etc/pynixd/join-ticket.json")
USERNS_RESTRICTION: Final = Path("/proc/sys/kernel/apparmor_restrict_unprivileged_userns")
"""Ubuntu's AppArmor switch, on by default there: a process with no profile cannot make a user namespace."""
USERNS_SYSCTL: Final = Path("/etc/sysctl.d/60-pynixd-userns.conf")
IDLE_LEASE: Final = Path("/run/pynixd-idle/lease.json")
"""The idle guard's `LEASE`. Not under `/run/pynixd`, which systemd empties when pynixd stops."""
# `--sealed-join-ticket` reads these: a CI job passes a secret through its environment, not its command line.
TICKET_ENV: Final = "PYNIXD_TICKET"
TICKET_KEY_ENV: Final = "PYNIXD_TICKET_KEY"
TICKET_CONTEXT_ENV: Final = "PYNIXD_TICKET_CONTEXT"
BUILT: Final = Path("/nix/var/nix/pynixd-built")
"""What pynixd built since the install, a path a line: `BUILT` of `record_built.py` and `push.py`."""
UNITS: Final = ("pynixd.socket", "pynixd.service")
IDLE_UNIT: Final = "pynixd-idle"
SPOT_NOTICE_UNIT: Final = "pynixd-spot-notice.service"
DARWIN: Final = sys.platform == "darwin"
# `launchdLabel` in `default.nix`.
LAUNCHD_LABEL: Final = "org.nixidae.pynixd"
LAUNCHD_JOB: Final = Path(f"/Library/LaunchDaemons/{LAUNCHD_LABEL}.plist")
LAUNCHD_LOG: Final = Path("/var/log/pynixd.log")
# Nix's darwin installer: `NIX_BUILD_GROUP_ID`, `NIX_FIRST_BUILD_UID` and
# `NIX_USER_COUNT` (`scripts/install-darwin-multi-user.sh`). 351, not 301:
# macOS 15 takes 300 to 304 for its own accounts.
BUILD_GROUP: Final = "nixbld"
BUILD_GID: Final = 350
FIRST_BUILD_UID: Final = 351
BUILD_USERS: Final = 32
SOCKET_WAIT: Final = 60.0


@dataclass(frozen=True, slots=True)
class Bundle:
    """What the tarball's build wrote into `manifest.json`: the store paths this program needs."""

    nix: Path
    profile: Path
    cacert: Path
    units: Path
    idle_guard: Path
    spot_notice: Path
    record_built: Path
    roots: Path

    @classmethod
    def read(cls, root: Path) -> Bundle:
        data = json.loads((root / "manifest.json").read_text())
        return cls(
            nix=Path(data["nix"]),
            profile=Path(data["profile"]),
            cacert=Path(data["cacert"]),
            units=Path(data["units"]),
            idle_guard=Path(data["idle_guard"]),
            spot_notice=Path(data["spot_notice"]),
            record_built=Path(data["record_built"]),
            roots=Path(data["roots"]),
        )


@dataclass(frozen=True, slots=True)
class StoreGc:
    """Garbage collection for a store that outlives its machine: pynixd's age rule, bounded by disk pressure."""

    max_age: int
    target_usage: float
    high_watermark: float


def _run(argv: list[str], *, stdin: Path | None = None) -> None:
    print(f"pynixd-install: {' '.join(argv)}", file=sys.stderr)
    if stdin is None:
        subprocess.run(argv, check=True)
        return
    with stdin.open("rb") as handle:
        subprocess.run(argv, check=True, stdin=handle)


def nix_conf(
    bundle: Bundle,
    trusted_users: list[str],
    extra: str,
    *,
    darwin: bool,
    case_sensitive: bool,
    builder: bool = False,
    enforce_sandbox: bool = False,
    build_group: str = "",
) -> str:
    """The machine's `nix.conf`.

    On Linux, builds run as auto-allocated users, so the installer adds no
    account. Outside the sandbox they need *build_group*: it may write to the
    store, and the daemon refuses a client that has it. On darwin `auto-allocate-uids` alone gives no build user
    (`user-lock.cc:242`), so builds run as the `nixbld` group's users.

    `use-case-hack` follows the store's file system. Nix turns it on for all
    of darwin (`archive.cc:23`); on a case-sensitive /nix it renames nothing
    that needs it, and with it off the store holds the names a Linux store
    holds.

    `extra` goes between the defaults and what pynixd's builds need. A later
    line replaces an earlier one, so `extra` may replace a default but not the
    build users: `experimental-features = nix-command` there would otherwise
    turn off `auto-allocate-uids`, and every build would fail.

    With *enforce_sandbox*, that includes `sandbox = true`: Nix's default on darwin is `false`, and pynixd's
    store with the setting refuses to start on it.
    """
    defaults = [
        "experimental-features = nix-command flakes",
        "max-jobs = auto",
        f"ssl-cert-file = {bundle.cacert}/etc/ssl/certs/ca-bundle.crt",
        # A builder takes large inputs as deltas, and only an optimising store keeps the `.links` they need
        # (`docs/design/delta-transfer.md`). Without it every input arrives as a whole NAR, silently.
        *(["auto-optimise-store = true"] if builder else []),
    ]
    users = (
        [f"build-users-group = {BUILD_GROUP}", f"use-case-hack = {'false' if case_sensitive else 'true'}"]
        if darwin
        else [
            f"build-users-group = {build_group}".rstrip(),
            "auto-allocate-uids = true",
            "use-cgroups = true",
            "extra-experimental-features = auto-allocate-uids cgroups",
        ]
    )
    required = [
        *users,
        *(["sandbox = true"] if enforce_sandbox else []),
        f"extra-trusted-users = {' '.join(['root', *trusted_users])}",
    ]
    body = extra if not extra or extra.endswith("\n") else extra + "\n"
    return "\n".join(defaults) + "\n" + body + "\n".join(required) + "\n"


def pynixd_conf(
    gha_cache: bool,
    reverse_initiator: dict[str, object] | None = None,  # object: JSON, which `ReverseInitiatorSettings` parses
    derivation_plugins: list[object] | None = None,  # object: JSON, which `DerivationPluginSpec` parses
    gc: StoreGc | None = None,
    *,
    deferred_optimise: bool = False,
    enforce_sandbox: bool = False,
    only_no_chroot: bool = False,
    record_built: Path | None = None,
) -> dict[str, object]:  # object: JSON, which `PynixdSettings` parses
    """pynixd on the daemon socket, serving the machine's store `/` with no daemon under it.

    With *gha_cache*, also the job's GitHub Actions cache, from `GHA_CACHE_CREDENTIALS`. With
    *reverse_initiator*, the machine is a builder: pynixd dials a controller and registers this store.
    With *derivation_plugins*, the store loads them. With *gc*, the store collects its garbage. With
    *deferred_optimise*, the store links a built output after its build answers. With *enforce_sandbox*, it builds
    only in the sandbox, and with *only_no_chroot* only what asks to leave it. With *record_built*, it is pynixd's
    post-build hook.
    """
    local: dict[str, object] = {
        "type": "local-socket",
        "store_path": "/",
        # A store at `/` reads as the machine's own daemon's unless it says otherwise.
        "managed": True,
    }
    if derivation_plugins:
        local["derivation_plugins"] = derivation_plugins
    if gc is not None:
        local["gc_max_age"] = gc.max_age
        local["gc_target_usage"] = gc.target_usage
        # Without it pynixd plans and refuses every pass, and the volume fills.
        local["gc_allow_execute"] = True
    if deferred_optimise:
        local["deferred_optimise"] = True
    if enforce_sandbox:
        local["enforce_sandbox"] = True
    if only_no_chroot:
        local["only_no_chroot"] = True
    if record_built is not None:
        # Not in nix.conf: a user's own Nix reads that, and a build into a private store would run the hook as
        # the user and fail. Not `nix_config`: pynixd then stops reading nix.conf's substituters.
        local["extra_env"] = {"NIX_CONFIG": f"post-build-hook = {record_built}"}
    stores: dict[str, object] = {"local": local}
    if gha_cache:
        stores["gha-cache"] = {"type": "gha-cache", "credentials_file": str(GHA_CACHE_CREDENTIALS)}
    conf: dict[str, object] = {
        "unix_path": str(DAEMON_SOCKET),
        "ssh_port": None,
        "http_port": None,
        "stores": stores,
    }
    if reverse_initiator is not None:
        conf["reverse_initiator"] = {"idle_lease": str(IDLE_LEASE), **reverse_initiator, "enabled": True}
    if gc is not None:
        conf["gc_high_watermark"] = gc.high_watermark
    return conf


def idle_units(guard: Path, seconds: float) -> dict[str, str]:
    """A timer that runs *guard* each minute: it powers the machine off after *seconds* with no build."""
    return {
        f"{IDLE_UNIT}.service": (
            "[Unit]\nDescription=Power off after a quiet spell\n\n"
            f"[Service]\nType=oneshot\nExecStart={guard} {seconds:g}\n"
        ),
        f"{IDLE_UNIT}.timer": (
            "[Unit]\nDescription=Power off after a quiet spell\n\n"
            "[Timer]\nOnBootSec=1min\nOnUnitActiveSec=1min\nAccuracySec=10s\n\n"
            "[Install]\nWantedBy=timers.target\n"
        ),
    }


def spot_notice_unit(watcher: Path) -> str:
    """A service that runs *watcher*: it powers the machine off at an EC2 spot interruption notice."""
    return (
        "[Unit]\nDescription=Power off at the spot interruption notice\nAfter=network-online.target\n\n"
        f"[Service]\nExecStart={watcher}\nRestart=always\nRestartSec=5s\n"
    )


@dataclass(frozen=True, slots=True)
class BuilderSettings:
    """What a builder set up from a join ticket writes: `pynixd_conf`'s inputs and `nix.conf` lines."""

    initiator: dict[str, object]  # object: JSON, which `ReverseInitiatorSettings` parses
    extra_conf: str
    derivation_plugins: list[object]  # object: JSON, which `DerivationPluginSpec` parses
    deferred_optimise: bool = False
    enforce_sandbox: bool = False
    only_no_chroot: bool = False


def builder_settings(ticket: JoinTicket) -> BuilderSettings:
    """The settings of a builder set up from *ticket*."""
    initiator: dict[str, object] = {"join_ticket": str(JOIN_TICKET), "system_features": ticket.system_features}
    if ticket.max_jobs is not None:
        initiator["max_jobs"] = ticket.max_jobs
    extra = f"extra-system-features = {' '.join(ticket.system_features)}\n" if ticket.system_features else ""
    return BuilderSettings(
        initiator,
        extra,
        list(ticket.derivation_plugins),
        ticket.deferred_optimise,
        ticket.enforce_sandbox,
        ticket.only_no_chroot,
    )


def initiator_ticket(initiator: dict[str, object]) -> JoinTicket | None:  # object: JSON, as `builder_settings`
    """The join ticket *initiator* names, which a provider's bootstrap writes before the installer runs.

    ``None`` when it names none, or the file is missing: such a builder never registers, and fails there.
    """
    path = initiator.get("join_ticket")
    if not isinstance(path, str) or not Path(path).is_file():
        return None
    return JoinTicket.model_validate_json(Path(path).read_text())


def open_sealed_ticket(environ: dict[str, str]) -> JoinTicket:
    """The join ticket that `TICKET_ENV` holds sealed, opened with `TICKET_KEY_ENV` and `TICKET_CONTEXT_ENV`."""
    missing = [name for name in (TICKET_ENV, TICKET_KEY_ENV, TICKET_CONTEXT_ENV) if not environ.get(name)]
    if missing:
        raise SystemExit(f"pynixd-install: --sealed-join-ticket needs {', '.join(missing)} in the environment")
    try:
        plain = unseal(environ[TICKET_ENV], ticket_key(environ[TICKET_KEY_ENV]), environ[TICKET_CONTEXT_ENV])
    except SealError as error:
        raise SystemExit(f"pynixd-install: {error}") from None
    return JoinTicket.model_validate_json(plain)


def write_ticket(ticket: JoinTicket) -> None:
    JOIN_TICKET.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(JOIN_TICKET, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as out:
        out.write(ticket.model_dump_json())


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    print(f"pynixd-install: wrote {path}", file=sys.stderr)


def hold(link: Path, target: Path) -> None:
    """Make *link* a root of the garbage collector for *target*, in place of what it held.

    A rename, so a pynixd that collects during a second install sees the old root or the new one, never neither.
    """
    link.parent.mkdir(parents=True, exist_ok=True)
    fresh = link.with_name(f"{link.name}.new")
    fresh.unlink(missing_ok=True)
    fresh.symlink_to(target)
    fresh.replace(link)


def case_sensitive(directory: Path) -> bool:
    """Whether the file system of *directory* tells `probe` from `PROBE`."""
    probe = directory / ".case-probe"
    probe.touch()
    try:
        return not (directory / ".CASE-PROBE").exists()
    finally:
        probe.unlink()


def _dscl(*args: str) -> None:
    _run(["/usr/bin/dscl", ".", *args])


def linux_build_group() -> None:
    try:
        grp.getgrnam(BUILD_GROUP)
    except KeyError:
        _run(["groupadd", "--system", BUILD_GROUP])


def darwin_build_users() -> None:
    """The `nixbld` group and its `_nixbld<N>` users, as Nix's darwin installer makes them.

    An account that exists is left as it is, so a second install changes nothing.
    """
    try:
        grp.getgrnam(BUILD_GROUP)
    except KeyError:
        _dscl("-create", f"/Groups/{BUILD_GROUP}")
        _dscl("-create", f"/Groups/{BUILD_GROUP}", "PrimaryGroupID", str(BUILD_GID))
        _dscl("-create", f"/Groups/{BUILD_GROUP}", "RealName", "Nix build group")
    for n in range(1, BUILD_USERS + 1):
        name = f"_nixbld{n}"
        try:
            pwd.getpwnam(name)
        except KeyError:
            path = f"/Users/{name}"
            _dscl("-create", path)
            for key, value in (
                ("UniqueID", str(FIRST_BUILD_UID + n - 1)),
                ("PrimaryGroupID", str(BUILD_GID)),
                ("NFSHomeDirectory", "/var/empty"),
                ("UserShell", "/sbin/nologin"),
                ("IsHidden", "1"),
                ("RealName", f"Nix build user {n}"),
            ):
                _dscl("-create", path, key, value)
        if name not in grp.getgrnam(BUILD_GROUP).gr_mem:
            _run(["/usr/sbin/dseditgroup", "-o", "edit", "-t", "user", "-a", name, BUILD_GROUP])


def _wait_for_socket(path: Path, timeout: float) -> None:
    """launchd has no `Type=notify`: pynixd is up when its socket takes a connection."""
    deadline = time.monotonic() + timeout
    while True:
        with socket.socket(socket.AF_UNIX) as client, contextlib.suppress(OSError):
            client.connect(str(path))
            return
        if time.monotonic() > deadline:
            raise SystemExit(f"pynixd-install: pynixd did not listen on {path} in {timeout:.0f} s; see {LAUNCHD_LOG}")
        time.sleep(0.2)


def start_launchd(bundle: Bundle) -> None:
    # A copy, not a link: launchd refuses a job whose file is not root's, and a store path is not a file it owns.
    shutil.copyfile(bundle.units / f"{LAUNCHD_LABEL}.plist", LAUNCHD_JOB)
    LAUNCHD_JOB.chmod(0o644)
    # A job a first install left loaded: `bootstrap` refuses to load it twice.
    subprocess.run(["/bin/launchctl", "bootout", f"system/{LAUNCHD_LABEL}"], check=False, capture_output=True)
    _run(["/bin/launchctl", "bootstrap", "system", str(LAUNCHD_JOB)])
    _wait_for_socket(DAEMON_SOCKET, SOCKET_WAIT)


def start_systemd(bundle: Bundle, idle_poweroff: float | None, spot_notice: bool = False) -> None:
    for unit in UNITS:
        target = UNIT_DIR / unit
        target.unlink(missing_ok=True)
        target.symlink_to(bundle.units / unit)
    extra: list[str] = []
    if idle_poweroff is not None:
        for name, text in idle_units(bundle.idle_guard, idle_poweroff).items():
            _write(UNIT_DIR / name, text)
        extra.append(f"{IDLE_UNIT}.timer")
    if spot_notice:
        _write(UNIT_DIR / SPOT_NOTICE_UNIT, spot_notice_unit(bundle.spot_notice))
        extra.append(SPOT_NOTICE_UNIT)
    systemctl = shutil.which("systemctl")
    if systemctl is None:
        raise SystemExit("pynixd-install: no systemctl; only systemd machines are supported")
    _run([systemctl, "daemon-reload"])
    # The service is `Type=notify`: `start` returns once pynixd says its listener is bound.
    _run([systemctl, "start", *UNITS, *extra])


def allow_build_userns() -> None:
    """Lift Ubuntu's user-namespace restriction now and on every boot. A builder's machine is pynixd's alone.

    A build that runs ``bwrap`` makes a user namespace of its own, and fails under the restriction
    (nixidae/nixidae#2250). A kernel without the switch needs nothing.
    """
    if not USERNS_RESTRICTION.exists():
        return
    USERNS_SYSCTL.parent.mkdir(parents=True, exist_ok=True)
    USERNS_SYSCTL.write_text("kernel.apparmor_restrict_unprivileged_userns = 0\n")
    USERNS_RESTRICTION.write_text("0\n")


def install(
    bundle: Bundle,
    trusted_users: list[str],
    extra: str,
    gha_cache: Path | None = None,
    reverse_initiator: dict[str, object] | None = None,  # object: JSON, which `ReverseInitiatorSettings` parses
    idle_poweroff: float | None = None,
    derivation_plugins: list[object] | None = None,  # object: JSON, which `DerivationPluginSpec` parses
    gc: StoreGc | None = None,
    spot_notice: bool = False,
    *,
    deferred_optimise: bool = False,
    enforce_sandbox: bool = False,
    only_no_chroot: bool = False,
    record_built: bool = False,
) -> None:
    if idle_poweroff is not None and DARWIN:
        raise SystemExit("pynixd-install: --idle-poweroff needs systemd")
    if spot_notice and DARWIN:
        raise SystemExit("pynixd-install: --spot-notice needs systemd")
    if record_built and only_no_chroot:
        raise SystemExit(
            "pynixd-install: --record-built excludes a pool with allow_no_chroot: it would publish its outputs"
        )
    for name in trusted_users:
        pwd.getpwnam(name)  # KeyError names a user the machine lacks, before anything is written.
    if gha_cache is not None:
        # The runtime token: root's alone, and gone with the runner.
        GHA_CACHE_CREDENTIALS.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(GHA_CACHE_CREDENTIALS, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as out:
            out.write(gha_cache.read_text())
    # First: Nix run as root defaults `build-users-group` to `nixbld`, and warns
    # in each command below when the group does not exist.
    if DARWIN:
        darwin_build_users()
    elif only_no_chroot:
        linux_build_group()
    _run([str(bundle.nix / "bin" / "nix-store"), "--load-db"], stdin=ROOT / "reginfo")
    hold(GC_ROOT, bundle.roots)
    _run([str(bundle.nix / "bin" / "nix-env"), "--profile", str(PROFILE), "--set", str(bundle.profile)])
    _write(
        NIX_CONF,
        nix_conf(
            bundle,
            trusted_users,
            extra,
            darwin=DARWIN,
            case_sensitive=case_sensitive(ROOT),
            builder=reverse_initiator is not None,
            enforce_sandbox=enforce_sandbox,
            build_group=BUILD_GROUP if only_no_chroot else "",
        ),
    )
    if record_built:
        # Empty, so that a job that builds nothing differs from one that records nothing.
        BUILT.write_text("")
        BUILT.chmod(0o644)
    conf = pynixd_conf(
        gha_cache is not None,
        reverse_initiator,
        derivation_plugins,
        gc,
        deferred_optimise=deferred_optimise,
        enforce_sandbox=enforce_sandbox,
        only_no_chroot=only_no_chroot,
        record_built=bundle.record_built if record_built else None,
    )
    _write(PYNIXD_CONF, json.dumps(conf, indent=2) + "\n")
    DAEMON_SOCKET.parent.mkdir(parents=True, exist_ok=True)
    if reverse_initiator is not None and not DARWIN:
        allow_build_userns()
    if DARWIN:
        start_launchd(bundle)
    else:
        start_systemd(bundle, idle_poweroff, spot_notice)


def store_gc(max_age: int | None, target_usage: float | None, high_watermark: float | None) -> StoreGc | None:
    """The `--gc-*` flags as one setting: all three, or none."""
    given = [value is not None for value in (max_age, target_usage, high_watermark)]
    if not any(given):
        return None
    if not all(given) or max_age is None or target_usage is None or high_watermark is None:
        raise SystemExit("pynixd-install: --gc-max-age, --gc-target-usage and --gc-high-watermark go together")
    return StoreGc(max_age, target_usage, high_watermark)


def main() -> None:
    parser = argparse.ArgumentParser(prog="pynixd-install", description=__doc__.splitlines()[0])
    parser.add_argument("--trusted-user", action="append", default=[], help="a user to add to trusted-users")
    parser.add_argument("--extra-conf", type=Path, help="a file appended to nix.conf")
    parser.add_argument(
        "--gha-cache",
        type=Path,
        metavar="CREDENTIALS",
        help="use the job's GitHub Actions cache: a JSON file of the runner's ACTIONS_* variables",
    )
    parser.add_argument(
        "--record-built",
        action="store_true",
        help=f"note each path that pynixd builds in {BUILT}, for /nix/.pynixd/push",
    )
    parser.add_argument(
        "--reverse-initiator",
        type=Path,
        metavar="SETTINGS",
        help="make this machine a builder: a JSON file of pynixd's reverse_initiator settings",
    )
    parser.add_argument(
        "--derivation-plugins",
        type=Path,
        metavar="SPECS",
        help="a JSON file of a list of derivation plugin specs the local store loads",
    )
    parser.add_argument(
        "--idle-poweroff",
        type=float,
        metavar="SECONDS",
        help="power the machine off after this many seconds with no build",
    )
    parser.add_argument(
        "--spot-notice",
        action="store_true",
        help="power the machine off at its EC2 spot interruption notice, so the store stops cleanly",
    )
    parser.add_argument(
        "--gc-max-age",
        type=int,
        metavar="SECONDS",
        help="collect a dead path unused this long: for a store that outlives the machine",
    )
    parser.add_argument("--gc-target-usage", type=float, metavar="FRACTION", help="disk usage a collection ends at")
    parser.add_argument("--gc-high-watermark", type=float, metavar="FRACTION", help="disk usage a collection starts at")
    parser.add_argument(
        "--sealed-join-ticket",
        action="store_true",
        help=f"make this machine a builder from the sealed join ticket in ${TICKET_ENV}, "
        f"opened with ${TICKET_KEY_ENV} and ${TICKET_CONTEXT_ENV}",
    )
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise SystemExit("pynixd-install: run as root")
    extra = args.extra_conf.read_text() if args.extra_conf is not None else ""
    reverse_initiator = None if args.reverse_initiator is None else json.loads(args.reverse_initiator.read_text())
    if reverse_initiator is not None and not isinstance(reverse_initiator, dict):
        raise SystemExit(f"pynixd-install: {args.reverse_initiator} holds no JSON object")
    plugins = None if args.derivation_plugins is None else json.loads(args.derivation_plugins.read_text())
    if plugins is not None and not isinstance(plugins, list):
        raise SystemExit(f"pynixd-install: {args.derivation_plugins} holds no JSON list")
    if args.sealed_join_ticket:
        if reverse_initiator is not None or plugins is not None:
            raise SystemExit(
                "pynixd-install: --sealed-join-ticket excludes --reverse-initiator and --derivation-plugins"
            )
        ticket = open_sealed_ticket(dict(os.environ))
        write_ticket(ticket)
        settings = builder_settings(ticket)
        reverse_initiator, plugins = settings.initiator, settings.derivation_plugins
        extra = settings.extra_conf + extra
        deferred_optimise, enforce_sandbox = settings.deferred_optimise, settings.enforce_sandbox
        only_no_chroot = settings.only_no_chroot
    else:
        ticket = None if reverse_initiator is None else initiator_ticket(reverse_initiator)
        deferred_optimise = ticket is not None and ticket.deferred_optimise
        enforce_sandbox = ticket is not None and ticket.enforce_sandbox
        only_no_chroot = ticket is not None and ticket.only_no_chroot
    gc = store_gc(args.gc_max_age, args.gc_target_usage, args.gc_high_watermark)
    install(
        Bundle.read(ROOT),
        args.trusted_user,
        extra,
        args.gha_cache,
        reverse_initiator,
        args.idle_poweroff,
        plugins,
        gc,
        args.spot_notice,
        deferred_optimise=deferred_optimise,
        enforce_sandbox=enforce_sandbox,
        only_no_chroot=only_no_chroot,
        record_built=args.record_built,
    )


if __name__ == "__main__":
    main()
