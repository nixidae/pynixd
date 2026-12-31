"""The installer's builder mode and its idle guard: nixidae/nixidae#1198.

Both are scripts in `nix/installer`, outside any package, so they load by path.
"""

from __future__ import annotations

import dataclasses
import importlib.util
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from pynixd.config import LocalSocketStoreSpec, PynixdSettings
from pynixd.provisioning.ticket import JoinTicket, seal
from pynixd.state_models import ClientRow, StateReport

if TYPE_CHECKING:
    from types import ModuleType

_DIR = Path(__file__).parent.parent.parent / "nix" / "installer"


def _load(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"installer_{name}", _DIR / f"{name}.py")
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {name}.py")
    module = importlib.util.module_from_spec(spec)
    # `dataclass` reads the class's module from `sys.modules`.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


install = _load("install")
guard = _load("idle_guard")
spot = _load("spot_notice")
record = _load("record_built")
push = _load("push")

BUILD_UID = 0x34000000


def test_a_builder_conf_parses_as_pynixd_settings_with_the_initiator_on() -> None:
    conf = install.pynixd_conf(False, {"join_ticket": "/etc/pynixd/join-ticket.json", "max_jobs": 4})
    settings = PynixdSettings.model_validate_json(json.dumps(conf))
    initiator = settings.reverse_initiator
    assert initiator.enabled
    assert initiator.join_ticket == Path("/etc/pynixd/join-ticket.json")
    assert initiator.max_jobs == 4


def test_a_ticket_s_plugins_reach_the_local_store() -> None:
    ticket = JoinTicket(token="t", system_features=["impure-cache"], derivation_plugins=[{"kind": "impure-cache"}])
    settings = install.builder_settings(ticket)
    conf = install.pynixd_conf(False, settings.initiator, settings.derivation_plugins)
    assert [spec.kind for spec in _local(conf).derivation_plugins] == ["impure-cache"]
    assert _local(install.pynixd_conf(False, settings.initiator)).derivation_plugins == ()


def test_a_ticket_s_deferred_optimise_reaches_the_local_store() -> None:
    on = install.builder_settings(JoinTicket(token="t", deferred_optimise=True))
    assert _local(install.pynixd_conf(False, on.initiator, deferred_optimise=on.deferred_optimise)).deferred_optimise
    off = install.builder_settings(JoinTicket(token="t"))
    assert not _local(
        install.pynixd_conf(False, off.initiator, deferred_optimise=off.deferred_optimise)
    ).deferred_optimise


@pytest.mark.parametrize("darwin", [False, True])
def test_a_ticket_s_enforce_sandbox_reaches_the_store_and_nix_conf(*, darwin: bool) -> None:
    """The store refuses to start when Nix's own `sandbox` is not true, and darwin's default is false. The pool's own
    lines may not lower it either: a later line wins."""
    bundle = install.Bundle(*[Path("/nix/store/x")] * len(dataclasses.fields(install.Bundle)))
    for enforce in (True, False):
        settings = install.builder_settings(JoinTicket(token="t", enforce_sandbox=enforce))
        assert settings.enforce_sandbox is enforce
        conf = install.pynixd_conf(False, settings.initiator, enforce_sandbox=settings.enforce_sandbox)
        assert _local(conf).enforce_sandbox is enforce
        text = install.nix_conf(
            bundle, [], "sandbox = false", darwin=darwin, case_sensitive=True, enforce_sandbox=enforce
        )
        named = [line for line in text.splitlines() if line.startswith("sandbox =")]
        assert named[-1] == ("sandbox = true" if enforce else "sandbox = false")


def test_the_pool_turns_a_builder_s_links_off() -> None:
    """``provisioning/ec2.py`` does it for a store that ends with its machine: its line is the last one."""
    bundle = install.Bundle(*[Path("/nix/store/x")] * len(dataclasses.fields(install.Bundle)))
    text = install.nix_conf(
        bundle, [], "auto-optimise-store = false\n", darwin=False, case_sensitive=True, builder=True
    )
    named = [line for line in text.splitlines() if line.startswith("auto-optimise-store")]
    assert named == ["auto-optimise-store = true", "auto-optimise-store = false"]


def test_a_ticket_s_only_no_chroot_reaches_the_store() -> None:
    for only in (True, False):
        settings = install.builder_settings(JoinTicket(token="t", only_no_chroot=only))
        assert settings.only_no_chroot is only
        conf = install.pynixd_conf(False, settings.initiator, only_no_chroot=settings.only_no_chroot)
        assert _local(conf).only_no_chroot is only


def test_builds_outside_the_sandbox_have_a_build_group(monkeypatch: pytest.MonkeyPatch) -> None:
    """It alone lets a build write to the store, and it is how the daemon knows a build that connects to it."""
    bundle = install.Bundle(*[Path("/nix/store/x")] * len(dataclasses.fields(install.Bundle)))
    text = install.nix_conf(bundle, [], "", darwin=False, case_sensitive=True, build_group=install.BUILD_GROUP)
    assert "build-users-group = nixbld" in text.splitlines()
    assert "build-users-group =" in install.nix_conf(bundle, [], "", darwin=False, case_sensitive=True).splitlines()

    ran: list[list[str]] = []
    monkeypatch.setattr(install, "_run", ran.append)
    monkeypatch.setattr(install, "BUILD_GROUP", "root")
    install.linux_build_group()
    monkeypatch.setattr(install, "BUILD_GROUP", "no-such-group")
    install.linux_build_group()
    assert ran == [["groupadd", "--system", "no-such-group"]]


def test_an_install_that_publishes_its_builds_is_not_outside_the_sandbox() -> None:
    bundle = install.Bundle(*[Path("/nix/store/x")] * len(dataclasses.fields(install.Bundle)))
    with pytest.raises(SystemExit, match="--record-built excludes a pool with allow_no_chroot"):
        install.install(bundle, [], "", only_no_chroot=True, record_built=True)


def test_the_installer_reads_the_ticket_the_initiator_names(tmp_path: Path) -> None:
    """A provider's bootstrap writes the ticket before the installer runs, so its store settings need no flag."""
    path = tmp_path / "join-ticket.json"
    path.write_text(JoinTicket(token="t", deferred_optimise=True).model_dump_json())
    ticket = install.initiator_ticket({"join_ticket": str(path)})
    assert ticket is not None
    assert ticket.deferred_optimise
    assert install.initiator_ticket({}) is None
    assert install.initiator_ticket({"join_ticket": str(tmp_path / "missing.json")}) is None


def _local(conf: dict[str, object]) -> LocalSocketStoreSpec:  # object: JSON, which `PynixdSettings` parses
    local = PynixdSettings.model_validate_json(json.dumps(conf)).stores["local"]
    assert isinstance(local, LocalSocketStoreSpec)
    return local


def test_a_conf_without_the_initiator_keeps_it_off() -> None:
    assert not PynixdSettings.model_validate_json(json.dumps(install.pynixd_conf(False))).reverse_initiator.enabled


def _userns_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restriction: str | None) -> tuple[Path, Path]:
    knob = tmp_path / "apparmor_restrict_unprivileged_userns"
    if restriction is not None:
        knob.write_text(restriction)
    conf = tmp_path / "sysctl.d" / "60-pynixd-userns.conf"
    monkeypatch.setattr(install, "USERNS_RESTRICTION", knob)
    monkeypatch.setattr(install, "USERNS_SYSCTL", conf)
    return knob, conf


def test_a_builder_lets_its_builds_make_user_namespaces(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """nixidae/nixidae#2250: Ubuntu's AppArmor restriction fails every ``bwrap`` a build runs."""
    knob, conf = _userns_paths(tmp_path, monkeypatch, "1\n")
    install.allow_build_userns()
    assert knob.read_text().strip() == "0"
    assert "kernel.apparmor_restrict_unprivileged_userns = 0" in conf.read_text().splitlines()


def test_a_kernel_without_the_restriction_is_left_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _knob, conf = _userns_paths(tmp_path, monkeypatch, None)
    install.allow_build_userns()
    assert not conf.exists()


@pytest.mark.parametrize(
    ("initiator", "lifted"), [({"join_ticket": "/etc/pynixd/join-ticket.json"}, True), (None, False)]
)
def test_only_a_builder_install_lifts_the_restriction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, initiator: dict[str, object] | None, lifted: bool
) -> None:
    """A plain install leaves the host's own security policy as it is."""
    knob, _conf = _userns_paths(tmp_path, monkeypatch, "1\n")
    monkeypatch.setattr(install, "_run", lambda *_a, **_k: None)
    monkeypatch.setattr(install, "_write", lambda *_a: None)
    monkeypatch.setattr(install, "nix_conf", lambda *_a, **_k: "")
    monkeypatch.setattr(install, "case_sensitive", lambda _root: True)
    monkeypatch.setattr(install, "start_systemd", lambda *_a, **_k: None)
    monkeypatch.setattr(install, "DAEMON_SOCKET", tmp_path / "daemon-socket" / "socket")
    bundle = install.Bundle(
        *(tmp_path / name for name in ("nix", "profile", "cacert", "units", "guard", "spot", "record", "roots"))
    )
    monkeypatch.setattr(install, "GC_ROOT", tmp_path / "gcroots" / "pynixd")
    install.install(bundle, [], "", reverse_initiator=initiator)
    assert (knob.read_text().strip() == "0") == lifted


def test_a_second_install_moves_the_root(tmp_path: Path) -> None:
    root = tmp_path / "gcroots" / "pynixd"
    (tmp_path / "old").mkdir()
    for target in (tmp_path / "old", tmp_path / "new"):
        install.hold(root, target)
        assert root.readlink() == target
    assert list(root.parent.iterdir()) == [root]


def test_a_remembered_store_collects_by_age_and_pressure() -> None:
    gc = install.StoreGc(max_age=86400, target_usage=0.8, high_watermark=0.9)
    conf = install.pynixd_conf(False, {"join_ticket": "/etc/pynixd/join-ticket.json"}, None, gc)
    local = _local(conf)
    assert (local.gc_max_age, local.gc_target_usage) == (86400, 0.8)
    assert local.gc_allow_execute, "limits without the permit delete nothing (nixidae/nixidae#2156)"
    assert PynixdSettings.model_validate_json(json.dumps(conf)).gc_high_watermark == 0.9
    plain = install.pynixd_conf(False, {"join_ticket": "/etc/pynixd/join-ticket.json"})
    assert (_local(plain).gc_max_age, _local(plain).gc_target_usage) == (None, None), "a fresh store keeps no age rule"
    assert not _local(plain).gc_allow_execute
    assert PynixdSettings.model_validate_json(json.dumps(plain)).gc_high_watermark is None


def test_only_a_recording_install_sets_the_hook(tmp_path: Path) -> None:
    record_built = tmp_path / "record"
    hook = {"NIX_CONFIG": f"post-build-hook = {record_built}"}
    assert _local(install.pynixd_conf(False, record_built=record_built)).environment == hook
    assert _local(install.pynixd_conf(False)).environment == {}


def test_the_hook_leaves_the_machine_s_substituters() -> None:
    """A ``nix_config`` on the store replaces the substituters of nix.conf, so the hook does not go there."""
    assert _local(install.pynixd_conf(False, record_built=Path("/record"))).nix_config is None


def test_the_three_programs_name_one_record() -> None:
    assert install.BUILT == record.BUILT == push.BUILT


def test_the_hook_adds_a_line_for_each_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(record, "BUILT", tmp_path / "built")
    for outputs in ("/nix/store/a-x /nix/store/b-x-dev", "/nix/store/c-y"):
        monkeypatch.setenv("OUT_PATHS", outputs)
        record.main()
    assert (tmp_path / "built").read_text().splitlines() == ["/nix/store/a-x", "/nix/store/b-x-dev", "/nix/store/c-y"]


def test_a_push_takes_each_path_once_less_the_excluded_ones() -> None:
    built = ["/nix/store/a-x", "/nix/store/b-uml-test-y", "/nix/store/a-x", "/nix/store/c-z"]
    assert push.chosen(built, None) == ["/nix/store/a-x", "/nix/store/b-uml-test-y", "/nix/store/c-z"]
    assert push.chosen(built, "(-uml-test-)") == ["/nix/store/a-x", "/nix/store/c-z"]


def test_a_push_with_no_token_does_nothing(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.delenv(push.TOKEN_ENV, raising=False)
    monkeypatch.setattr(sys, "argv", ["push", "example"])
    push.main()
    assert "pushes nothing" in capsys.readouterr().err


def test_the_gc_flags_go_together() -> None:
    assert install.store_gc(None, None, None) is None
    assert install.store_gc(60, 0.8, 0.9) == install.StoreGc(60, 0.8, 0.9)
    with pytest.raises(SystemExit, match="go together"):
        install.store_gc(60, None, 0.9)


def test_the_spot_notice_unit_runs_the_watcher_again_when_it_dies() -> None:
    unit = install.spot_notice_unit(Path("/nix/store/x-spot/bin/pynixd-spot-notice"))
    assert "ExecStart=/nix/store/x-spot/bin/pynixd-spot-notice\n" in unit
    assert "Restart=always" in unit


@pytest.mark.parametrize(("status", "notice"), [(200, True), (404, False), (401, False), (500, False)])
def test_only_an_answered_instance_action_is_a_notice(status: int, notice: bool) -> None:
    assert spot.noticed(status) is notice


def test_the_idle_timer_runs_the_guard_with_the_limit() -> None:
    units = install.idle_units(Path("/nix/store/x-guard/bin/pynixd-idle-guard"), 900.0)
    assert "ExecStart=/nix/store/x-guard/bin/pynixd-idle-guard 900\n" in units["pynixd-idle.service"]
    assert "OnUnitActiveSec=1min" in units["pynixd-idle.timer"]


def test_a_build_user_process_is_a_build() -> None:
    assert guard.building([0, 1000, BUILD_UID + 5])
    assert not guard.building([0, 1000, 65534])
    # The first id past the range belongs to no build.
    assert not guard.building([BUILD_UID + (128 << 16)])
    assert not guard.building([BUILD_UID - 1])


def test_quiet_counts_from_the_latest_of_boot_and_changes() -> None:
    assert guard.quiet_for(1000.0, 100.0, []) == 900.0
    assert guard.quiet_for(1000.0, 100.0, [400.0, 700.0]) == 300.0
    # A file older than the boot, from the image, does not make the machine look idle sooner.
    assert guard.quiet_for(1000.0, 100.0, [50.0]) == 900.0


def test_a_lease_sets_the_limit_with_the_margin() -> None:
    assert guard.limit(600.0, None) == 600.0
    assert guard.limit(600.0, '{"idle_seconds": 90.0, "boot_seconds": 90.0}') == 90.0 + guard.LEASE_MARGIN
    assert guard.limit(20.0, '{"idle_seconds": 3600}') == 3600 + guard.LEASE_MARGIN, "a lease may lengthen it too"
    both = '{"idle_seconds": 10, "boot_seconds": 40, "housekeeping_seconds": 600}'
    assert guard.limit(900.0, both) == 600 + guard.LEASE_MARGIN, "the guard ends a machine that still uploads"
    assert guard.limit(900.0, '{"idle_seconds": 10, "housekeeping_seconds": null}') == 10 + guard.LEASE_MARGIN


@pytest.mark.parametrize(
    "text", ["", "{", "[]", '{"boot_seconds": 1}', '{"idle_seconds": "soon"}', '{"idle_seconds": -1}']
)
def test_a_lease_the_guard_cannot_read_keeps_its_own_limit(text: str) -> None:
    assert guard.limit(600.0, text) == 600.0


def test_quiet_counts_from_the_lease(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(guard, "process_uids", list)
    monkeypatch.setattr(guard, "DB_FILES", ())
    monkeypatch.setattr(guard, "SEEN", tmp_path / "build-seen")
    monkeypatch.setattr(guard, "LEASE", tmp_path / "lease.json")
    since_boot = guard.quiet()
    (tmp_path / "lease.json").write_text('{"idle_seconds": 60}')
    assert guard.quiet() < 1.0 < since_boot, "the controller counts idle from registration, when the lease comes"


def test_the_installer_puts_the_lease_where_the_guard_reads_it() -> None:
    assert install.IDLE_LEASE == guard.LEASE
    conf = install.pynixd_conf(False, {"join_ticket": "/etc/pynixd/join-ticket.json"})
    assert PynixdSettings.model_validate_json(json.dumps(conf)).reverse_initiator.idle_lease == guard.LEASE
    mine = install.pynixd_conf(False, {"idle_lease": "/run/elsewhere.json"})
    assert PynixdSettings.model_validate_json(json.dumps(mine)).reverse_initiator.idle_lease == Path(
        "/run/elsewhere.json"
    )


def _clients(*rows: dict[str, object]) -> str:
    return StateReport(clients=[ClientRow.model_validate(row) for row in rows]).model_dump_json(exclude_none=True)


BUILDING = {"transport": "ssh", "user": "root", "connected_s": 900.0, "op": "BuildDerivation", "op_s": 808.0}
IDLE = {"transport": "ssh", "user": "root", "connected_s": 900.0}
HOLDING = {"transport": "ssh", "user": "root", "connected_s": 900.0, "holds_roots": True}
ASKING = {"transport": "unix", "user": "root", "connected_s": 0.1, "op": "PynixdState", "op_s": 0.0, "watching": True}
HEALTH = {
    "transport": "reverse",
    "user": "reverse-initiator",
    "connected_s": 900.0,
    "op": "PynixdHostHealthStream",
    "op_s": 900.0,
    "watching": True,
}


@pytest.mark.parametrize(
    ("state", "serving"),
    [
        (_clients(BUILDING, HEALTH, ASKING), True),
        (_clients(IDLE, HEALTH, ASKING), False),
        (_clients(HOLDING, HEALTH), True),
        (_clients(), False),
        (None, False),
        ("", False),
        ("[]", False),
    ],
    ids=["an operation", "only watching", "holding outputs", "no session", "no answer", "empty", "not an object"],
)
def test_pynixd_serving_an_operation_keeps_the_builder(state: str | None, serving: bool) -> None:
    """nixidae/nixidae#2045: Nix registers a large output as root and writes nothing for minutes.

    A controller's health stream and the guard's own `pynixd state` only watch: a hung controller holds its stream
    open, and the guard must still end the builder.
    """
    assert guard.serving(state) is serving


def test_quiet_is_zero_while_pynixd_serves_an_operation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(guard, "process_uids", list)
    monkeypatch.setattr(guard, "DB_FILES", ())
    monkeypatch.setattr(guard, "SEEN", tmp_path / "build-seen")
    monkeypatch.setattr(guard, "LEASE", tmp_path / "lease.json")
    answer: list[str | None] = [None]
    monkeypatch.setattr(guard, "read_state", lambda _pynixd: answer[0])
    assert guard.quiet(tmp_path / "pynixd") > 1.0
    answer[0] = _clients(BUILDING)
    assert guard.quiet(tmp_path / "pynixd") == 0.0
    answer[0] = _clients(IDLE)
    assert guard.quiet(tmp_path / "pynixd") < 1.0, "quiet counts from the last time the guard saw an operation"


def test_the_guard_asks_the_pynixd_the_installer_puts_in_the_profile() -> None:
    assert guard.PYNIXD == install.PROFILE / "bin" / "pynixd"


def test_a_pynixd_that_is_not_there_answers_nothing(tmp_path: Path) -> None:
    assert guard.read_state(tmp_path / "pynixd") is None


def test_a_pynixd_that_fails_answers_nothing_and_the_journal_says_why(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A query that fails reads as quiet: the reason must reach the journal, or a guard that never asks goes unseen."""
    failing = tmp_path / "pynixd"
    failing.write_text("#!/bin/sh\necho '{\"clients\": []}'\necho 'pynixd: no pynixd daemon found' >&2\nexit 1\n")
    failing.chmod(0o755)
    assert guard.read_state(failing) is None
    assert "no pynixd daemon found" in capsys.readouterr().err


def test_process_uids_reads_proc(tmp_path: Path) -> None:
    (tmp_path / "1").mkdir()
    (tmp_path / "self").mkdir()
    assert guard.process_uids(tmp_path) == [(tmp_path / "1").stat().st_uid]


KEY_TEXT = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="
"""32 bytes, base64: `ticket_key`'s form."""


def _sealed_env(ticket: JoinTicket, context: str = '{"pool":"gha"}') -> dict[str, str]:
    key = bytes(range(32))
    return {
        install.TICKET_ENV: seal(ticket.model_dump_json(), key, context),
        install.TICKET_KEY_ENV: KEY_TEXT,
        install.TICKET_CONTEXT_ENV: context,
    }


def test_a_sealed_ticket_opens_with_its_key_and_context() -> None:
    ticket = JoinTicket(token="t0ken", system_features=["gha"], max_jobs=2)
    assert install.open_sealed_ticket(_sealed_env(ticket)) == ticket


def test_a_sealed_ticket_with_another_context_stops_the_install() -> None:
    env = _sealed_env(JoinTicket(token="t0ken"))
    env[install.TICKET_CONTEXT_ENV] = '{"pool":"other"}'
    with pytest.raises(SystemExit, match="does not open"):
        install.open_sealed_ticket(env)


def test_a_missing_variable_is_named() -> None:
    env = _sealed_env(JoinTicket(token="t0ken"))
    del env[install.TICKET_KEY_ENV]
    with pytest.raises(SystemExit, match=install.TICKET_KEY_ENV):
        install.open_sealed_ticket(env)


def test_a_ticket_gives_the_builder_its_features_and_slots() -> None:
    builder = install.builder_settings(JoinTicket(token="t", system_features=["gha", "kvm"], max_jobs=3))
    conf = install.pynixd_conf(False, builder.initiator)
    settings = PynixdSettings.model_validate_json(json.dumps(conf)).reverse_initiator
    assert (settings.join_ticket, settings.max_jobs) == (install.JOIN_TICKET, 3)
    assert builder.extra_conf == "extra-system-features = gha kvm\n"
    assert install.builder_settings(JoinTicket(token="t")).extra_conf == ""
