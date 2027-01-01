"""The limits that a rule sets for one build: docs/design/rules.md, nixidae/nixidae#2410."""

from __future__ import annotations

import json
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest
import structlog
from anyio import wait_all_tasks_blocked

from nix_daemon_protocol.ids import RequestId
from pynixd import metrics
from pynixd.command_options import PynixdOption
from pynixd.connection import ClientConn
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.goals.build_derivation import BuildDerivationGoal
from pynixd.limits import Limit, SetLimit, terms_from, what_ended
from pynixd.reach import RouteSource
from pynixd.routes import RouteError, Ruling, read_route
from pynixd.serde import BuildDerivationResponse, BuildMode, BuildResult, BuildResultStatus, LogNext
from pynixd.session_options import DaemonHeader, limited
from pynixd.store.sandbox_builder import build_overrides
from pynixd.system_features import terms_of, with_terms
from pynixd.terms import Terms
from pynixd_store.builder.local import memory_limit_message
from tests._conftest.client_options import set_options
from tests._conftest.execution import request
from tests.goal_group import goals_running, result_of
from tests.unit.test_build_derivation_goal import FakeEngine
from tests.unit.test_holder_limits import _QueueScheduler
from tests.unit.test_host_rules import NOTHING, _build, _built, _client, _engine, _host, _plan
from tests.unit.test_pool_only import World
from tests.unit.test_routes import BIG, DRV, _ensure, _parsed

if TYPE_CHECKING:
    from collections.abc import Mapping

    from nix_daemon_protocol.logs import LogMessage
    from pynixd.goals.engine import GoalEngine
    from pynixd.routes import Rule
    from pynixd.serde import SetOptionsRequest

HOST = DaemonHeader(max_build_jobs=0, max_silent_time=3600, build_cores=6)
RULE = "pynixd-rule"
GIB = 2**30


def _set(**limits: int) -> dict[Limit, SetLimit]:
    return {Limit(name): SetLimit(value, RULE, RouteSource.CLIENT) for name, value in limits.items()}


# ── The answer ────────────────────────────────────────────────────


@pytest.mark.parametrize("wrong", [-1, 2**31, 1.5, "4", True])
@pytest.mark.parametrize("name", ["cores", "timeout", "maxSilent"])
def test_a_limit_is_a_whole_number_that_the_wire_can_carry(name: str, wrong: object) -> None:
    with pytest.raises(RouteError, match=rf"limits\.{name}"):
        read_route({"limits": {name: wrong}})


def test_the_largest_and_the_smallest_number_and_null() -> None:
    limits = read_route({"limits": {"cores": 0, "timeout": 2**31 - 1, "maxSilent": None}}).limits
    assert limits is not None
    assert limits.given() == {Limit.CORES: 0, Limit.TIMEOUT: 2**31 - 1}


@pytest.mark.parametrize("wrong", [0, 2**26 - 1, 2**63, 1.5, "4", True])
def test_a_memory_limit_is_bytes_from_64_mib(wrong: object) -> None:
    with pytest.raises(RouteError, match=r"limits\.memory"):
        read_route({"limits": {"memory": wrong}})
    limits = read_route({"limits": {"memory": 16 * GIB}}).limits
    assert limits is not None
    assert limits.given() == {Limit.MEMORY: 16 * GIB}


def test_an_unknown_limit_is_named() -> None:
    with pytest.raises(RouteError, match=r"limits\.max-silent-time"):
        read_route({"limits": {"max-silent-time": 3}})


def test_pydantics_own_words_do_not_reach_the_client() -> None:
    with pytest.raises(RouteError) as error:
        read_route({"pool": {"name": "big"}, "builders": ["sg1"]})
    assert str(error.value) == (
        "the rule gave no route: the answer: 'pool' and 'builders' are two places, and a build has one"
    )


# ── The options of the build ──────────────────────────────────────


def _nix(options: SetOptionsRequest | None) -> dict[str, str]:
    """The three settings as Nix reads them: the overrides after the header."""
    read = build_overrides(options)
    return {name: read.get(name, "unset") for name in ("cores", "timeout", "max-silent-time")}


def test_a_rule_replaces_what_it_names_and_leaves_the_rest() -> None:
    options = set_options(build_cores=8, max_silent_time=600, overrides={"timeout": "60", "log-lines": "5"})
    assert limited(options, {}, HOST) is options
    assert _nix(limited(options, _set(cores=4), HOST)) == {"cores": "4", "timeout": "60", "max-silent-time": "600"}
    raised = limited(options, _set(timeout=7200, maxSilent=0), HOST)
    assert _nix(raised) == {"cores": "8", "timeout": "7200", "max-silent-time": "0"}
    assert raised is not None
    assert raised.overrides == {"timeout": "7200", "log-lines": "5"}
    assert options.overrides == {"timeout": "60", "log-lines": "5"}, "the session's own set is as it was"


def test_nixs_old_names_do_not_win_over_the_rule() -> None:
    """A Nix daemon applies the overrides after the header, with these names too."""
    old = {"build-cores": "64", "build-timeout": "60", "build-max-silent-time": "60"}
    new = limited(set_options(overrides=old), _set(cores=4, timeout=5, maxSilent=6), HOST)
    assert new is not None
    assert (new.build_cores, int(new.max_silent_time), new.overrides) == (4, 6, {"timeout": "5"})
    kept = limited(set_options(overrides=old), _set(cores=4), HOST)
    assert kept is not None
    assert kept.overrides == {"build-timeout": "60", "build-max-silent-time": "60"}


def test_the_memory_limit_never_travels_as_a_setting() -> None:
    """A daemon that does not know a setting builds without it, with one warning."""
    assert limited(None, _set(memory=GIB), HOST) is None
    options = limited(set_options(), _set(cores=2, memory=GIB), HOST)
    assert options is not None
    assert (options.build_cores, options.overrides) == (2, {})


def test_a_client_with_no_options_gets_this_hosts_for_the_rest() -> None:
    options = limited(None, _set(timeout=5), HOST)
    assert _nix(options) == {"cores": "6", "timeout": "5", "max-silent-time": "3600"}
    assert options is not None
    assert int(options.max_build_jobs) == 1, "0 says 'not here' to a successor"


# ── Several rules ─────────────────────────────────────────────────


async def _ruling(
    host: tuple[Rule, ...], client: ClientConn, mode: BuildMode = BuildMode.NORMAL
) -> tuple[Ruling, dict[str, tuple[int, str]]]:
    engine, _ = _engine(host)
    async with engine.running():
        ruling = await engine.route(engine.rules_for([client]), DRV, _parsed(), mode)
    return ruling, {str(name): (limit.value, limit.rule) for name, limit in ruling.limits.items()}


def _with(answer: object) -> ClientConn:
    return _client({PynixdOption.RULE: json.dumps(answer)})


async def test_the_last_rule_that_sets_a_limit_decides_that_one() -> None:
    host = _host({"limits": {"cores": 1, "timeout": 10}}, {"limits": {"cores": 2}}, BIG)
    ruling, limits = await _ruling(host, _with({"limits": {"maxSilent": 0}}))
    assert limits == {"cores": (2, "/1.nix"), "timeout": (10, "/0.nix"), "maxSilent": (0, RULE)}
    assert ruling.place is not None
    assert ruling.place.rule == "/2.nix"


async def test_a_limit_alone_names_no_place() -> None:
    """A place would replace the ``--builders`` of the session."""
    ruling, limits = await _ruling(_host({"limits": {"cores": 1}}), _client())
    assert ruling.place is None
    assert limits == {"cores": (1, "/0.nix")}


async def test_the_limits_of_the_host_count_for_a_client_that_names_a_place() -> None:
    rule = {**BIG, "limits": {"cores": 1}}
    ruling, limits = await _ruling(_host(rule), _client(overrides={"builders": ""}))
    assert ruling.place is None
    assert limits == {"cores": (1, "/0.nix")}


@pytest.mark.parametrize("mode", list(BuildMode))
async def test_the_limits_count_for_a_check_and_a_repair_and_the_place_does_not(mode: BuildMode) -> None:
    goal, _, _ = await _built(_host({**BIG, "limits": {"cores": 1}}), mode)
    assert {str(name): limit.value for name, limit in goal._limits.items()} == {"cores": 1}
    assert (goal._route is None) == (mode is not BuildMode.NORMAL)


async def test_the_counter_and_the_log_know_a_rule_with_limits_alone() -> None:
    def count(result: str, source: str) -> float:
        return float(metrics.ROUTES.labels(result=result, source=source)._value.get())

    keys = [("limits", "host"), ("pool", "host"), ("none", "host"), ("limits", "client"), ("pool", "client")]
    before = {key: count(*key) for key in keys}
    with structlog.testing.capture_logs() as logs:
        await _ruling(_host({"limits": {"cores": 1}}), _with({**BIG, "limits": {"timeout": 9}}))
    assert [count(*key) - before[key] for key in keys] == [1, 0, 0, 0, 1]
    [event] = [each for each in logs if each["event"] == "route_taken"]
    assert event["limits"] == ["'/0.nix' sets cores = 1", "'pynixd-rule' sets timeout = 9"]


# ── What a client reads ───────────────────────────────────────────


@pytest.mark.parametrize(
    ("host", "client", "says"),
    [
        (
            [{"by name": True, "p1": {**BIG, "limits": {"timeout": 60, "cores": 4}}}],
            None,
            [
                "'/0.nix' sends 1 of 2 builds to pool 'big': p1-1\n",
                "'/0.nix' sets cores = 4, timeout = 60 for 1 of 2 builds: p1-1\n",
            ],
        ),
        ([NOTHING], {"limits": {"cores": 0}}, ["'pynixd-rule' sets cores = 0 for 2 of 2 builds: p1-1, p2-1\n"]),
        (
            [{"limits": {"cores": 1}}],
            {"limits": {}},
            [
                "'/0.nix' sets cores = 1 for 2 of 2 builds: p1-1, p2-1\n",
                "'pynixd-rule' says nothing about any of 2 builds\n",
            ],
        ),
        (
            [{"by name": True, "p1": {"limits": {"timeout": 60}}, "p2": {"limits": {"timeout": 90}}}],
            None,
            ["'/0.nix' sets timeout = 60 to 90 for 2 of 2 builds: p1-1, p2-1\n"],
        ),
        (
            [{"by name": True, "p1": {"limits": {"memory": GIB}}, "p2": {"limits": {"memory": 16 * GIB}}}],
            None,
            ["'/0.nix' sets memory = 1 GiB to 16 GiB for 2 of 2 builds: p1-1, p2-1\n"],
        ),
    ],
)
async def test_the_plan_says_the_limits(host: list[object], client: object, says: list[str]) -> None:
    options = {} if client is None else {PynixdOption.RULE: json.dumps(client)}
    assert await _plan(_host(*host), options) == says


async def test_a_build_with_limits_says_no_line_of_its_own() -> None:
    _, said = await _build(_host({"limits": {"cores": 1}}))
    assert said == []


# ── The build and the wait ────────────────────────────────────────


def _goal(
    scheduler: _QueueScheduler,
    name: str,
    limits: Mapping[Limit, SetLimit],
    request_id: int = 1,
    plugins: tuple[str, ...] = (),
) -> BuildDerivationGoal:
    engine = FakeEngine(cast("Any", scheduler))
    cast("SimpleNamespace", engine.ctx).daemon_header = HOST
    engine.request_id = RequestId(request_id)
    goal = BuildDerivationGoal(cast("GoalEngine", engine), with_terms(request(name), terms_from(limits, plugins)))
    goal.limits = limits
    return goal


async def test_the_limits_of_one_build_do_not_change_the_request() -> None:
    """``max-jobs`` and ``keep-going`` count for each build of the request, and these are this host's defaults."""
    scheduler = _QueueScheduler()
    queue = scheduler.queue
    client = _client()
    limited_one, plain = _goal(scheduler, "limited", _set(cores=2)), _goal(scheduler, "plain", {})
    async with goals_running(limited_one.engine), goals_running(plain.engine):
        for goal in (limited_one, plain):
            await goal.subscribe(client)
            await goal.start()
            await goal.wait_until_it_reached_the_queue()
            assert queue.max_jobs_of(RequestId(1)) is None
            assert queue._keeps_going[RequestId(1)]
        first, second = queue.queue
        assert first.options is not None
        assert first.options.build_cores == 2
        assert second.options is None
        for goal in (limited_one, plain):
            goal.cancel()


async def _ends_after(goal: BuildDerivationGoal, scheduler: _QueueScheduler, *, ran: float, client: ClientConn) -> Any:
    """The result of *goal* for a build that has run *ran* seconds and then ends well, unless the goal leaves it."""
    await goal.subscribe(client)
    with anyio.fail_after(10):
        return await _ended(goal, scheduler, ran)


async def _ended(goal: BuildDerivationGoal, scheduler: _QueueScheduler, ran: float) -> Any:
    async with goals_running(goal.engine):
        await goal.start()
        await goal.wait_until_it_reached_the_queue()
        [build] = scheduler.queue.queue
        build.started_at = build.last_output_at = time.monotonic() - ran
        built = BuildDerivationResponse(result=BuildResult(status=BuildResultStatus.BUILT))
        cast("Any", goal)._wait_for_local_paths = _no_wait
        await scheduler.queue.complete(build.build_id, built)
        return (await goal.result()).result


async def test_the_scheduler_gives_the_build_its_own_options() -> None:
    world = World()
    session, own = set_options(max_build_jobs=7), set_options(build_cores=3)
    build_id, _ = await world.scheduler.build_derivation(
        request("a"), from_goal_path=True, goal_request_id=RequestId(1), options=session, runs_with=own
    )
    assert world.scheduler.queue.by_id[build_id].options is own
    assert world.scheduler.queue.max_jobs_of(RequestId(1)) == 7


async def test_the_answer_of_the_rules_reaches_the_build() -> None:
    limits = _set(cores=3)
    _, _, engine = await _ensure(lambda: Ruling(limits=limits))
    assert engine.build_goals[0].limits == limits  # type: ignore[attr-defined]  # what the goal sets


@pytest.mark.parametrize(("limits", "terms"), [(_set(cores=3), Terms()), (_set(memory=GIB), Terms(memory=GIB))])
async def test_a_memory_limit_makes_the_request_one_with_terms(limits: dict[Limit, SetLimit], terms: Terms) -> None:
    _, _, engine = await _ensure(lambda: Ruling(limits=limits))
    assert engine.early_features, "the goal asks before it has a request: a pool launches, and the inputs wait"
    assert all(named >= terms.features for named in engine.early_features)
    [goal] = engine.build_goals
    assert terms_of(goal.request) == terms
    assert isinstance(goal.request, BuildWithTermsRequest) is (terms != Terms())


async def test_a_build_that_met_its_memory_limit_names_the_rule() -> None:
    said = memory_limit_message(request("a").drv_path, GIB, 1)
    assert what_ended(said, _set(memory=GIB, cores=1)) == "'pynixd-rule' sets memory = 1 GiB"
    assert what_ended(said, _set(memory=2 * GIB)) is None, "the limit of another client"
    assert what_ended(said, _set(timeout=1)) is None
    goal = _goal(scheduler := _QueueScheduler(), "a", _set(memory=GIB))
    read = await _times_out(goal, scheduler, said, BuildResultStatus.PERMANENT_FAILURE)
    assert read == f"{said}\n'pynixd-rule' sets memory = 1 GiB"


async def test_words_in_the_log_of_a_failed_build_blame_no_rule() -> None:
    """The error of a build that failed by itself holds the last lines of its log."""
    log = "Cannot build 'x'.\nReason: builder failed with exit code 1.\nLast 2 log lines:\n> "
    log += "test timed out after 60 seconds\n> Reason: ended by the memory limit of 1 GiB, on 1 core."
    goal = _goal(scheduler := _QueueScheduler(), "a", _set(timeout=60, memory=GIB))
    assert await _times_out(goal, scheduler, log, BuildResultStatus.PERMANENT_FAILURE) == log


@pytest.mark.parametrize(
    ("theirs", "plugins", "reads"),
    [
        (2 * GIB, (), "a memory limit of 2 GiB"),
        (None, (), "no memory limit and no plugin"),
        (GIB, ("marking",), "a memory limit of 1 GiB and the plugin 'marking'"),
    ],
)
async def test_a_client_whose_terms_do_not_count_reads_so(
    theirs: int | None, plugins: tuple[str, ...], reads: str
) -> None:
    """Two derivations of one request can resolve to one build too: neither may lose its limit without a word."""
    scheduler = _QueueScheduler()
    first = _goal(scheduler, "a", _set(cores=1) if theirs is None else _set(memory=theirs), 1, plugins)
    second = _goal(scheduler, "a", _set(memory=GIB), 2)
    said: list[str] = []
    client = _client()

    async def send(message: LogMessage) -> None:
        if isinstance(message, LogNext):
            said.append(message.text)

    cast("Any", client).send = send
    await second.subscribe(client)
    with anyio.fail_after(10):
        async with goals_running(first.engine), goals_running(second.engine):
            for goal in (first, second):
                await goal.start()
                await goal.wait_until_it_reached_the_queue()
            [build] = scheduler.queue.queue
            assert build.limits is first.limits
            for goal in (first, second):
                goal.cancel()
    assert said == [
        f"pynixd: this build started before, for another request, with {reads}. Your request has a memory limit of 1 GiB\n"
    ]


async def _no_wait(paths: object) -> None:
    del paths


async def test_a_rule_that_raises_a_limit_raises_the_wait_of_its_client_too() -> None:
    scheduler = _QueueScheduler()
    client = _client(overrides={"timeout": "5"})
    goal = _goal(scheduler, "long", _set(timeout=600))
    seen: list[tuple[object, object]] = []
    inner = goal._wait_for

    async def wait(scheduler_: Any, build: Any, build_id: Any, answer: Any, mine: Any) -> Any:
        seen.append((build.options, mine))
        return await inner(scheduler_, build, build_id, answer, mine)

    cast("Any", goal)._wait_for = wait
    result = await _ends_after(goal, scheduler, ran=60, client=client)
    assert result.status == BuildResultStatus.BUILT
    [(queued, mine)] = seen
    assert queued is mine is not None, "else the client leaves its own build at its old limit"
    assert client.options is not None
    assert client.options.overrides == {"timeout": "5"}


async def _times_out(
    goal: BuildDerivationGoal,
    scheduler: _QueueScheduler,
    message: str,
    status: BuildResultStatus = BuildResultStatus.TIMED_OUT,
) -> str:
    async with goals_running(goal.engine):
        await goal.start()
        await goal.wait_until_it_reached_the_queue()
        [build] = scheduler.queue.queue
        ended = BuildResult(status=status, error_msg=message)
        await scheduler.queue.complete(build.build_id, BuildDerivationResponse(result=ended))
        return str((await goal.result()).result.error_msg)


async def test_a_build_that_a_limit_ends_names_the_rule() -> None:
    said = await _times_out(
        _goal(scheduler := _QueueScheduler(), "a", _set(cores=2, timeout=5)), scheduler, "timed out after 5 seconds"
    )
    assert said == "timed out after 5 seconds\n'pynixd-rule' sets timeout = 5"


@pytest.mark.parametrize(
    ("limits", "message"),
    [
        (_set(cores=2), "timed out after 5 seconds"),
        (_set(timeout=0), "timed out after 5 seconds"),
        (_set(timeout=5), "no machine of pool 'big' took the build within 5 seconds"),
        (_set(timeout=60), "timed out after 5 seconds"),
        (_set(timeout=5), "timed out after 5 seconds of silence"),
    ],
)
async def test_an_end_that_no_limit_of_a_rule_made_names_none(limits: dict[Limit, SetLimit], message: str) -> None:
    assert await _times_out(_goal(scheduler := _QueueScheduler(), "a", limits), scheduler, message) == message


def test_of_two_limits_the_one_that_passed_is_named() -> None:
    limits = _set(timeout=5, maxSilent=2)
    assert what_ended("timed out after 2 seconds", limits) == "'pynixd-rule' sets maxSilent = 2"
    assert what_ended("timed out after 5 seconds", limits) == "'pynixd-rule' sets timeout = 5"
    assert what_ended("timed out after 2 seconds of silence", _set(timeout=2, maxSilent=2)) == (
        "'pynixd-rule' sets maxSilent = 2"
    )


@pytest.mark.parametrize(
    ("owner", "says"),
    [
        (RouteSource.HOST, "'/r.nix' sets timeout = 3"),
        (RouteSource.CLIENT, "a rule of another client sets timeout = 3"),
    ],
)
async def test_a_client_that_joins_reads_whose_rule_ended_the_build(owner: RouteSource, says: str) -> None:
    """Its own limit is the same, or it would build again (``test_holder_limits.py``)."""
    scheduler = _QueueScheduler()
    starts = _goal(scheduler, "a", {Limit.TIMEOUT: SetLimit(3, "/r.nix", owner)}, 1)
    joins = _goal(scheduler, "a", _set(timeout=3), 2)
    with anyio.fail_after(10):
        async with goals_running(starts.engine), goals_running(joins.engine):
            for goal in (starts, joins):
                await goal.start()
                await goal.wait_until_it_reached_the_queue()
            [build] = scheduler.queue.queue
            ended = BuildResult(status=BuildResultStatus.TIMED_OUT, error_msg="timed out after 3 seconds")
            await scheduler.queue.complete(build.build_id, BuildDerivationResponse(result=ended))
            results = [str((await goal.result()).result.error_msg) for goal in (starts, joins)]
    assert results == ["timed out after 3 seconds\n'/r.nix' sets timeout = 3", f"timed out after 3 seconds\n{says}"]


async def test_a_rule_for_the_cores_gives_a_client_without_options_no_time_to_wait() -> None:
    """The build gets this host's `max-silent-time`, 3600. The client that joins never asked for it."""
    scheduler = _QueueScheduler()
    build_id, _ = await scheduler.queue.enqueue(
        request("a"), from_goal_path=True, goal_request_id=RequestId(99), options=set_options()
    )
    goal = _goal(scheduler, "a", _set(cores=2))
    build = scheduler.queue.by_id[build_id]
    build.started_at = build.last_output_at = time.monotonic() - 5000
    await goal.subscribe(_client())
    async with goals_running(goal.engine):
        await goal.start()
        await goal.wait_until_it_reached_the_queue()
        await wait_all_tasks_blocked()
        assert RequestId(1) in build.holders, "it left the build that is silent for longer than 3600 seconds"
        goal.cancel()


@pytest.mark.parametrize(
    ("ran", "says"),
    [(10, "timed out after 5 seconds\n'pynixd-rule' sets timeout = 5"), (1, "timed out after 3 seconds of silence")],
)
async def test_a_client_that_joins_leaves_at_its_rules_time_and_blames_no_rule_for_the_others(
    ran: float, says: str
) -> None:
    scheduler = _QueueScheduler()
    build_id, shared = await scheduler.queue.enqueue(
        request("a"), from_goal_path=True, goal_request_id=RequestId(99), options=set_options(max_silent_time=3)
    )
    build = scheduler.queue.by_id[build_id]
    build.started_at = build.last_output_at = time.monotonic() - ran
    # The same silence as the first client's, or this one would build again.
    goal = _goal(scheduler, "a", _set(timeout=5, maxSilent=3))
    if ran < 5:
        ended = BuildResult(status=BuildResultStatus.TIMED_OUT, error_msg="timed out after 3 seconds of silence")
        async with goals_running(goal.engine):
            await goal.start()
            await goal.wait_until_it_reached_the_queue()
            await scheduler.queue.complete(build_id, BuildDerivationResponse(result=ended))
            result = await goal.result()
    else:
        with anyio.fail_after(10):
            result = await result_of(goal)
        assert not shared.done()
    assert str(result.result.error_msg) == says
