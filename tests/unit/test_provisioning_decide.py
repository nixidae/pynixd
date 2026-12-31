"""What the provisioner launches and terminates, rule by rule. nixidae/nixidae#1198."""

from __future__ import annotations

import dataclasses

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import ProvisioningPoolSettings
from pynixd.provisioning.decide import (
    Backlog,
    Decision,
    EndReason,
    Held,
    InstanceState,
    Pool,
    Want,
    attribute,
    backlog_machines,
    claiming_pool,
    decide,
    pool_of,
)

ARM = Pool(
    name="arm", systems=frozenset({"aarch64-linux"}), max_instances=3, slots=2, idle_seconds=60, launch_timeout=100
)
KVM = Pool(name="kvm", systems=frozenset({"x86_64-linux"}), features=frozenset({"kvm"}), max_instances=2)
ARM_BUILD = Want("aarch64-linux")


def _running(id_: str, builds: int = 0, idle_since: float | None = 0.0, notice: float | None = None) -> Held:
    return Held(
        id=id_,
        pool="arm",
        state=InstanceState.RUNNING,
        launched_at=0,
        builds=builds,
        idle_since=idle_since,
        notice=notice,
    )


@pytest.mark.parametrize("free", [False, True])
def test_a_machine_that_its_provider_takes_back_is_left_to_it_only_where_that_costs_less(free: bool) -> None:
    """``docs/design/end-notice.md``: AWS takes nothing for the first hour of a machine that it ends itself."""
    once = dataclasses.replace(ARM, single_use=True)
    used = dataclasses.replace(_running("i-1", notice=120), used=True, free_when_interrupted=free)
    retiring = dataclasses.replace(_running("i-2", notice=120), retiring=True, free_when_interrupted=free)

    ends = decide([once], [], [used, retiring], now=100).terminate

    assert ends == ({} if free else {"i-1": EndReason.USED, "i-2": EndReason.LACKING})


@pytest.mark.parametrize("free", [False, True])
def test_a_machine_that_outlives_its_notice_is_ended(free: bool) -> None:
    late = dataclasses.replace(_running("i-1", builds=1, notice=120), free_when_interrupted=free)
    assert decide([ARM], [], [late], now=179) == Decision()
    assert decide([ARM], [], [late], now=180) == Decision(terminate={"i-1": EndReason.INTERRUPTED})


def test_a_build_counts_against_the_first_pool_that_builds_it() -> None:
    wide = Pool(name="wide", systems=frozenset({"x86_64-linux"}), features=frozenset({"kvm", "big"}))
    counts = attribute(
        [KVM, wide],
        [Want("x86_64-linux", frozenset({"kvm"})), Want("x86_64-linux", frozenset({"big"})), Want("riscv64-linux")],
    )
    assert counts == {"kvm": 1, "wide": 1}


def test_waiting_builds_launch_one_instance_per_slots_worth() -> None:
    assert decide([ARM], [ARM_BUILD] * 3, [], now=0) == Decision(launch={"arm": 2})


def test_a_pool_launches_no_more_than_its_maximum() -> None:
    assert decide([ARM], [ARM_BUILD] * 20, [], now=0) == Decision(launch={"arm": 3})


def test_a_pending_instance_and_a_free_slot_count_as_supply() -> None:
    pending = Held(id="i-1", pool="arm", state=InstanceState.PENDING, launched_at=0)
    half = _running("i-2", builds=1, idle_since=None)
    # 4 waiting: the pending instance takes 2, the half-busy one 1, so one more instance.
    assert decide([ARM], [ARM_BUILD] * 4, [pending, half], now=10) == Decision(launch={"arm": 1})


def test_an_instance_under_notice_gives_no_slot() -> None:
    leaving = _running("i-1", notice=50.0)
    assert decide([ARM], [ARM_BUILD], [leaving], now=10) == Decision(launch={"arm": 1})


def test_an_idle_instance_ends_after_idle_seconds_only_when_nothing_waits() -> None:
    idle = _running("i-1", idle_since=0.0)
    assert decide([ARM], [], [idle], now=59) == Decision()
    assert decide([ARM], [], [idle], now=60) == Decision(terminate={"i-1": EndReason.IDLE})
    assert decide([ARM], [ARM_BUILD], [idle], now=600).terminate == {}


def test_the_idle_limit_is_the_boot_time_within_the_pools_bounds() -> None:
    bounded = Pool(name="arm", systems=frozenset({"aarch64-linux"}), idle_seconds=60, idle_max_seconds=200)
    assert [bounded.idle_limit(boot) for boot in (None, 10.0, 90.0, 500.0)] == [60, 60, 90.0, 200]
    assert ARM.idle_limit(500.0) == 500.0, "no maximum: the boot time, which launch_timeout bounds"


def test_an_instance_that_booted_long_idles_as_long() -> None:
    slow = Held(id="i-1", pool="arm", state=InstanceState.RUNNING, launched_at=0, idle_since=0.0, boot_seconds=90.0)
    assert decide([ARM], [], [slow], now=89) == Decision()
    assert decide([ARM], [], [slow], now=90) == Decision(terminate={"i-1": EndReason.IDLE})


def test_a_busy_instance_is_never_ended_as_idle() -> None:
    assert decide([ARM], [], [_running("i-1", builds=1, idle_since=None)], now=10_000) == Decision()


def test_the_minimum_stays_up_and_is_filled() -> None:
    floor = Pool(name="arm", systems=frozenset({"aarch64-linux"}), min_instances=1, max_instances=3, idle_seconds=60)
    assert decide([floor], [], [], now=0) == Decision(launch={"arm": 1})
    assert decide([floor], [], [_running("i-1"), _running("i-2", idle_since=5.0)], now=1000) == Decision(
        terminate={"i-1": EndReason.IDLE}
    )


def test_an_instance_stuck_pending_is_ended_and_replaced() -> None:
    stuck = Held(id="i-1", pool="arm", state=InstanceState.PENDING, launched_at=0)
    assert decide([ARM], [ARM_BUILD], [stuck], now=101) == Decision(
        launch={"arm": 1}, terminate={"i-1": EndReason.LAUNCH_TIMEOUT}
    )


GATED = Pool(
    name="gated",
    systems=frozenset({"x86_64-linux"}),
    features=frozenset({"aws"}),
    mandatory_features=frozenset({"aws"}),
)


def test_a_pool_with_mandatory_features_counts_only_builds_that_need_them() -> None:
    assert attribute([GATED], [Want("x86_64-linux"), Want("x86_64-linux", frozenset({"aws"}))]) == {"gated": 1}


def test_a_build_a_busy_store_holds_counts_only_after_the_pools_wait() -> None:
    patient = Pool(name="patient", systems=frozenset({"x86_64-linux"}), pressure_wait=60.0)
    assert attribute([patient], [Want("x86_64-linux", held_for=59.0)]) == {}
    assert attribute([patient], [Want("x86_64-linux", held_for=60.0)]) == {"patient": 1}
    assert attribute([patient], [Want("x86_64-linux")]) == {"patient": 1}, "a build no store can take counts at once"


SPOT = Pool(
    name="spot",
    systems=frozenset({"aarch64-linux"}),
    features=frozenset({"aws-spot"}),
    mandatory_features=frozenset({"aws-spot"}),
)


def test_a_build_that_names_the_pool_needs_not_its_mandatory_features() -> None:
    """A client's `builders` named the pool: that asks for it. Unnamed, the build must require `aws-spot` (#1425)."""
    assert not SPOT.builds(Want("aarch64-linux"))
    assert SPOT.builds(Want("aarch64-linux", frozenset({"aws-spot"})))
    assert SPOT.builds(Want("aarch64-linux", pools=("spot",)))


def test_a_build_that_names_another_pool_never_comes_here() -> None:
    assert not SPOT.builds(Want("aarch64-linux", frozenset({"aws-spot"}), pools=("other",)))
    assert not ARM.builds(Want("aarch64-linux", pools=("spot",)))


def test_naming_a_pool_waives_no_system_and_no_feature() -> None:
    assert not SPOT.builds(Want("x86_64-linux", pools=("spot",)))
    assert not SPOT.builds(Want("aarch64-linux", frozenset({"kvm"}), pools=("spot",)))


ONCE = Pool(name="once", systems=frozenset({"x86_64-linux"}), max_instances=2, single_use=True, idle_seconds=60)
ONCE_BUILD = Want("x86_64-linux")


def _once(id_: str, builds: int, used: bool, idle_since: float | None = None) -> Held:
    return Held(
        id=id_,
        pool="once",
        state=InstanceState.RUNNING,
        launched_at=0,
        builds=builds,
        idle_since=idle_since,
        used=used,
    )


def test_a_used_instance_ends_as_its_build_ends_while_builds_wait() -> None:
    # A waiting build skips the idle rule; a used instance must end anyway, or it holds the room for ever.
    done = _once("i-1", builds=0, used=True, idle_since=10)
    assert decide([ONCE], [ONCE_BUILD], [done], now=11) == Decision(
        launch={"once": 1}, terminate={"i-1": EndReason.USED}
    )


def test_a_used_instance_that_builds_gives_no_slot_and_keeps_its_room() -> None:
    building = _once("i-1", builds=1, used=True)
    # One instance's room is left, so the three waiting builds get one launch, not two.
    assert decide([ONCE], [ONCE_BUILD] * 3, [building], now=5) == Decision(launch={"once": 1})


def test_an_idle_unused_single_use_instance_takes_a_waiting_build() -> None:
    fresh = _once("i-1", builds=0, used=False, idle_since=0)
    assert decide([ONCE], [ONCE_BUILD], [fresh], now=5) == Decision()


def test_a_machine_that_works_after_its_builds_is_not_at_its_end() -> None:
    """Whatever would end it: its idle time, its one build, or what it lacks. It has its place in the pool meanwhile."""
    idle = dataclasses.replace(_running("i-1", idle_since=0.0), works_until=600.0)
    assert decide([ARM], [], [idle], now=100) == Decision()
    assert decide([ARM], [], [dataclasses.replace(idle, works_until=None)], now=100).terminate == {
        "i-1": EndReason.IDLE
    }
    one = dataclasses.replace(ONCE, max_instances=1)
    used = dataclasses.replace(_once("i-1", builds=0, used=True, idle_since=10), works_until=600.0)
    assert decide([one], [ONCE_BUILD], [used], now=11) == Decision(), "a second machine for a pool of one"
    small = dataclasses.replace(ARM, max_instances=1)
    lacks = dataclasses.replace(idle, retiring=True)
    assert decide([small], [ARM_BUILD], [lacks], now=11) == Decision()
    refused = dataclasses.replace(idle, store_id=StoreId("s"))
    assert decide([small], [dataclasses.replace(ARM_BUILD, gave_up=frozenset({StoreId("s")}))], [refused], now=11) == (
        Decision()
    )


def test_a_machine_that_works_counts_against_the_maximum_before_the_minimum() -> None:
    once = dataclasses.replace(ONCE, max_instances=1, min_instances=1)
    used = dataclasses.replace(_once("i-1", builds=0, used=True, idle_since=10), works_until=600.0)
    assert decide([once], [], [used], now=11) == Decision()
    assert decide([once], [], [], now=11) == Decision(launch={"once": 1})


def test_a_machine_that_works_takes_a_build() -> None:
    idle = dataclasses.replace(_running("i-1", idle_since=0.0), works_until=600.0)
    assert decide([ARM], [ARM_BUILD] * 2, [idle], now=100) == Decision()


def test_a_build_with_two_pools_goes_to_the_one_that_has_a_place() -> None:
    """The machine of the first pool takes no more builds and still works, so that pool starts none."""
    once = dataclasses.replace(ONCE, max_instances=1)
    other = dataclasses.replace(ONCE, name="other", max_instances=1)
    want = dataclasses.replace(ONCE_BUILD, pools=("once", "other"))
    used = dataclasses.replace(_once("i-1", builds=0, used=True, idle_since=10), works_until=600.0)
    assert attribute([once, other], [want], [used], now=11) == {"other": 1}
    assert attribute([once, other], [want], [dataclasses.replace(used, works_until=None)], now=11) == {"once": 1}


def test_a_machine_under_notice_that_works_holds_no_place() -> None:
    leaving = dataclasses.replace(_running("i-1", notice=50.0), works_until=600.0)
    small = dataclasses.replace(ARM, max_instances=1)
    assert decide([small], [ARM_BUILD], [leaving], now=10) == Decision(launch={"arm": 1})


def test_only_a_pool_whose_machines_have_a_bucket_for_results_waits_for_their_work() -> None:
    pool = {"name": "big", "template": "t", "systems": ["x86_64-linux"]}

    def seconds(bucket: dict[str, object] | None, **more: object) -> float:
        plugins = [] if bucket is None else [{"kind": "impure-cache", "bucket": bucket}]
        return pool_of(
            ProvisioningPoolSettings.model_validate({**pool, "derivation_plugins": plugins, **more})
        ).housekeeping_seconds

    url = "s3://cache/pool?region=eu-north-1"
    assert seconds({"url": url, "publish_from": 1000}) == 600.0
    assert seconds({"url": url, "publish_from": 1000}, housekeeping_seconds=0) == 0.0
    assert seconds({"url": url}) == 0.0
    assert seconds(None) == 0.0


def test_a_single_use_pool_has_one_slot() -> None:
    pool = {"name": "once", "template": "t", "systems": ["x86_64-linux"], "single_use": True}
    assert pool_of(ProvisioningPoolSettings.model_validate(pool)).single_use
    with pytest.raises(ValueError, match="a single_use pool has one slot, not 2"):
        ProvisioningPoolSettings.model_validate({**pool, "slots": 2})


def test_used_means_nothing_without_single_use() -> None:
    # `used` comes from the store's drain mark; a notice drain on another pool must not end it early.
    drained = Held(id="i-1", pool="arm", state=InstanceState.RUNNING, launched_at=0, idle_since=0, used=True)
    assert decide([ARM], [ARM_BUILD], [drained], now=5) == Decision()


GRAVITON = Pool(
    name="graviton",
    systems=frozenset({"aarch64-linux"}),
    max_instances=1,
    slots=2,
    claim_weight=3.0,
    boot_seconds=30.0,
)


def _claim(
    expected: float | None,
    *,
    pools: tuple[Pool, ...] = (GRAVITON,),
    want: Want = ARM_BUILD,
    boots: dict[str, float] | None = None,
    taken: dict[str, int] | None = None,
    cooling: frozenset[str] = frozenset(),
    free: frozenset[str] = frozenset(),
) -> str | None:
    return claiming_pool(pools, want, expected, boots or {}, taken or {}, cooling, free)


def test_a_build_longer_than_the_weighted_boot_is_claimed() -> None:
    """nixidae/nixidae#1736: 3 boots of 30 s are 90 s."""
    assert _claim(90.0) == "graviton"
    assert _claim(89.0) is None


def test_a_build_of_unknown_length_is_not_claimed() -> None:
    assert _claim(None) is None


def test_a_measured_boot_replaces_the_pools_guess() -> None:
    assert _claim(90.0, boots={"graviton": 40.0}) is None
    assert _claim(120.0, boots={"graviton": 40.0}) == "graviton"


def test_a_pool_without_a_weight_claims_nothing() -> None:
    assert _claim(10_000.0, pools=(ARM,)) is None


def test_a_cooling_pool_claims_nothing() -> None:
    assert _claim(600.0, cooling=frozenset({"graviton"})) is None


def test_a_pool_whose_every_slot_is_taken_claims_nothing() -> None:
    assert _claim(600.0, taken={"graviton": 1}) == "graviton"
    assert _claim(600.0, taken={"graviton": 2}) is None


def test_a_free_slot_of_a_registered_machine_claims_any_build() -> None:
    """nixidae/nixidae#1740: a running machine takes work before the stores outside its pool."""
    assert _claim(None, free=frozenset({"graviton"})) == "graviton"
    assert _claim(10.0, free=frozenset({"graviton"}), cooling=frozenset({"graviton"})) == "graviton"
    assert _claim(10.0) is None, "no free slot: a short build waits for no boot"
    assert _claim(10.0, pools=(ARM,), free=frozenset({"arm"})) is None, "a pool without a weight claims nothing"


def test_the_first_pool_that_builds_it_decides() -> None:
    """As `attribute` counts it: the claim and the demand name the same pool."""
    assert _claim(600.0, pools=(ARM, GRAVITON)) is None
    assert _claim(600.0, want=Want("x86_64-linux")) is None


FLEET = Pool(
    name="fleet",
    systems=frozenset({"aarch64-linux"}),
    max_instances=8,
    slots=2,
    idle_seconds=60,
    claim_weight=3.0,
    boot_seconds=30.0,
    unknown_build_seconds=20.0,
)
"""A machine pays for 90 s of backlog on each slot."""


def test_a_backlog_pays_for_machines_beside_the_slots_already_there() -> None:
    """nixidae/nixidae#1740: 4500 s on 48 slots and one machine of 2 is 90 s each."""
    assert backlog_machines(FLEET, Backlog(known_seconds=4500.0, slots=48), boot=30.0) == 1
    assert backlog_machines(FLEET, Backlog(known_seconds=4499.0, slots=48), boot=30.0) == 0


def test_many_short_builds_pay_for_the_whole_pool() -> None:
    """57000 builds with no history, at 20 s each, on 48 slots: every machine the pool may run."""
    assert backlog_machines(FLEET, Backlog(unknown=57_000, slots=48), boot=30.0) == 8


def test_a_small_backlog_the_stores_clear_soon_pays_for_none() -> None:
    assert backlog_machines(FLEET, Backlog(known_seconds=40 * 20.0, slots=48), boot=30.0) == 0


def test_a_build_with_no_history_counts_its_pools_price() -> None:
    assert Backlog(known_seconds=100.0, unknown=3).seconds(FLEET) == 160.0


def test_a_longer_boot_needs_a_longer_backlog() -> None:
    assert backlog_machines(FLEET, Backlog(known_seconds=4500.0, slots=48), boot=40.0) == 0


def test_a_pool_without_a_weight_launches_for_no_backlog() -> None:
    assert backlog_machines(ARM, Backlog(known_seconds=1e9), boot=30.0) == 0


def _fleet(id_: str, builds: int = 0, idle_since: float | None = 0.0) -> Held:
    return Held(id=id_, pool="fleet", state=InstanceState.RUNNING, launched_at=0, builds=builds, idle_since=idle_since)


def test_a_paid_pool_launches_what_its_backlog_pays_for_with_no_build_waiting() -> None:
    assert decide([FLEET], [], [_fleet("i-1")], now=10, paid={"fleet": 3}) == Decision(launch={"fleet": 2})


def test_the_backlog_launches_no_more_than_the_pools_maximum() -> None:
    held = [_fleet(f"i-{n}", builds=1, idle_since=None) for n in range(7)]
    assert decide([FLEET], [], held, now=10, paid={"fleet": 8}) == Decision(launch={"fleet": 1})


def test_a_machine_the_backlog_pays_for_stays_while_idle() -> None:
    idle = [_fleet("i-1"), _fleet("i-2", idle_since=5.0)]
    assert decide([FLEET], [], idle, now=1000, paid={"fleet": 2}) == Decision()
    assert decide([FLEET], [], idle, now=1000, paid={"fleet": 1}) == Decision(terminate={"i-1": EndReason.IDLE})
    assert decide([FLEET], [], idle, now=1000) == Decision(terminate={"i-1": EndReason.IDLE, "i-2": EndReason.IDLE})


def test_the_backlog_setting_reaches_the_pool() -> None:
    settings = {"name": "g", "template": "t", "systems": ["aarch64-linux"], "unknown_build_seconds": 12}
    assert pool_of(ProvisioningPoolSettings.model_validate(settings)).unknown_build_seconds == 12.0


def test_a_pool_weight_comes_from_its_settings() -> None:
    settings = {"name": "g", "template": "t", "systems": ["aarch64-linux"], "claim_weight": 3, "boot_seconds": 33}
    pool = pool_of(ProvisioningPoolSettings.model_validate(settings))
    assert (pool.claim_weight, pool.boot_seconds) == (3.0, 33.0)


BAD = StoreId("bad")
GAVE_UP = Want("aarch64-linux", gave_up=frozenset({BAD}))
"""A build that failed on the builder BAD too often. nixidae/nixidae#2411."""


def _bad(builds: int = 0, idle_since: float | None = 0.0) -> Held:
    return dataclasses.replace(_running("i-bad", builds=builds, idle_since=idle_since), store_id=BAD)


def test_the_free_slot_of_a_builder_that_a_build_gave_up_on_is_none_for_it() -> None:
    assert decide([ARM], [GAVE_UP], [_bad()], now=10) == Decision(launch={"arm": 1})
    assert decide([ARM], [ARM_BUILD], [_bad()], now=10) == Decision(), "another build takes it"
    assert decide([ARM], [GAVE_UP, ARM_BUILD], [_bad(), _running("i-2", builds=1)], now=10) == Decision()


def test_a_builder_that_no_waiting_build_can_use_ends_as_an_idle_one_does() -> None:
    assert decide([ARM], [GAVE_UP], [_bad()], now=59).terminate == {}
    assert decide([ARM], [GAVE_UP], [_bad()], now=60).terminate == {"i-bad": EndReason.IDLE}
    assert decide([ARM], [GAVE_UP, ARM_BUILD], [_bad()], now=60).terminate == {}, "a build waits that it can take"


def test_a_full_pool_gives_up_an_idle_builder_for_a_build_that_cannot_use_it() -> None:
    one = dataclasses.replace(ARM, max_instances=1, min_instances=1)
    assert decide([one], [GAVE_UP], [_bad()], now=1) == Decision(
        launch={"arm": 1}, terminate={"i-bad": EndReason.LACKING}
    )
    assert decide([one], [GAVE_UP], [_bad(builds=1, idle_since=None)], now=1) == Decision(), "its other build goes on"
    assert decide([one], [GAVE_UP, ARM_BUILD], [_bad()], now=1) == Decision(), "a build waits that it can take"


def test_a_retiring_instance_gives_no_slot_and_ends_when_it_holds_no_build() -> None:
    """It has a free slot, but not for the build that waits. nixidae/nixidae#2170."""
    pool = Pool("two", frozenset({"aarch64-linux"}), max_instances=1, slots=2)
    building = Held("i-1", "two", InstanceState.RUNNING, launched_at=0, builds=1, retiring=True)
    assert decide([pool], [Want("aarch64-linux")], [building], now=10) == Decision(launch={"two": 1})
    idle = Held("i-1", "two", InstanceState.RUNNING, launched_at=0, idle_since=9, retiring=True)
    assert decide([pool], [], [idle], now=10) == Decision(terminate={"i-1": EndReason.LACKING})
