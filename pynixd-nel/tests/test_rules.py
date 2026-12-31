"""A rule in Nix: what it sees, what it cannot reach, and how it ends."""

from __future__ import annotations

import gc
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

import anyio
import huggorm
import pytest

from pynixd.config import PynixdSettings
from pynixd.routes import (
    Ask,
    ClientFacts,
    DrvFacts,
    Facts,
    InputFacts,
    MemoryFacts,
    RequestRule,
    RouteError,
    Rule,
    RulePlugin,
    read_route,
)
from pynixd.rule_plugin import rule_plugin
from pynixd_nel import Nel, Options, RuleError
from pynixd_nel.rules import KEPT_HEAP

pytestmark = pytest.mark.anyio

SPINS = (
    "{ ... }: let n = builtins.genList (x: x) 1000; s = f: builtins.foldl' (a: b: a + f b) 0 n;"
    " in s (a: s (b: s (c: s (d: a + b + c + d))))"
)
KEEPS_A_GIBIBYTE = (
    "{ ... }: let keep = builtins.genList (i: let l = builtins.genList (x: x + i) 100000; in builtins.deepSeq l l) 200;"
    " in builtins.length (builtins.deepSeq keep keep)"
)


def drv(name: str = "chromium-unwrapped-151.0", pname: str = "chromium-unwrapped") -> Facts:
    facts = DrvFacts(
        path=f"/nix/store/00000000000000000000000000000000-{name}.drv",
        name=name,
        pname=pname,
        system="aarch64-linux",
        builder="/bin/bash",
        features=["big-parallel"],
        outputs={"out": "/nix/store/0-x", "ca": None},
        inputs=[InputFacts(name="clang-21", path="/nix/store/0-clang-21.drv")],
        attrs=["name", "src"],
        fixedOutput=False,
        preferLocal=False,
        expectedSeconds=None,
        expectedMemory=MemoryFacts(base=1 << 33, perCore=1 << 30),
        mode="build",
    )
    return Facts(drv=facts, client=ClientFacts(transport="unix", user="carl"))


@pytest.fixture
def rules() -> RulePlugin:
    return Nel(Options())


async def answer(rules: RulePlugin, text: str, facts: Facts | None = None) -> object:
    async with rules.open(text) as ask:
        return await ask(facts or drv())


async def test_a_rule_uses_the_labels_of_the_rules_before_it(rules: RulePlugin) -> None:
    text = "{ labels, ... }: if labels ? engine then { limits.cores = labels.engine.cores; } else { }"
    marked = drv().model_copy(update={"labels": {"engine": {"cores": 64}}})
    async with rules.open(text) as ask:
        assert await ask(marked) == {"limits": {"cores": 64}}
        assert await ask(drv()) == {}


async def test_the_rule_of_the_guide(rules: RulePlugin) -> None:
    text = """
      { drv, lib }:
      let arch = { x86_64-linux = "x86"; aarch64-linux = "arm"; }.${drv.system} or null;
      in lib.optionalAttrs (drv.pname == "chromium-unwrapped" && arch != null) {
        pool = { name = "aws-${arch}-big"; timeout = 300; };
      }"""
    async with rules.open(text) as ask:
        assert await ask(drv()) == {"pool": {"name": "aws-arm-big", "timeout": 300}}
        assert await ask(drv("hello-2.12", "hello")) == {}


async def test_a_rule_sees_every_fact(rules: RulePlugin) -> None:
    seen = await answer(rules, "{ drv, client, labels }: { inherit drv client labels; }")
    assert seen == json.loads(drv().model_dump_json())
    assert await answer(rules, "{ drv, ... }: drv.expectedMemory.base / drv.expectedMemory.perCore") == 8
    assert await answer(rules, "{ client, ... }: [ client.user client.sshKey ]") == ["carl", None]


@pytest.mark.parametrize(
    ("text", "words"),
    [
        ("{ drv, lib }: drv.nme", ["attribute 'nme' missing", "«string»:1:15", "Did you mean one of name or pname?"]),
        ('{ ... }: throw "not on a Sunday"', ["not on a Sunday"]),
        ("{ drv", ["syntax error", "«string»:1:6"]),
        ("{ drv, lbi }: { }", ["the rule asks for 'lbi', and a rule gets 'client' and 'drv' and 'labels' and 'lib'"]),
        ('{ pool.name = "big"; }', ["this is a value of the type attrs", "{ drv, lib }: { }"]),
        ("drv: { }", ["does not name its arguments"]),
        ("builtins.head", ["does not name its arguments"]),
        ("{ drv, ... }: { pool = x: x; }", ["cannot convert a function to JSON"]),
    ],
)
async def test_a_wrong_rule_says_what_is_wrong(rules: RulePlugin, text: str, words: list[str]) -> None:
    with pytest.raises(RuleError) as refused:
        await answer(rules, text)
    said = str(refused.value)
    assert all(each in said for each in words), said
    assert "\x1b" not in said


PAGE = Path(os.environ.get("PYNIXD_RULES_PAGE", Path(__file__).parents[2] / "docs/rules.md"))


@pytest.mark.skipif(not PAGE.exists(), reason="the package builds without the docs; `checks.nel` brings them")
async def test_each_example_of_the_reference_answers(rules: RulePlugin) -> None:
    examples = re.findall(r"^```nix\n(.*?)^```$", PAGE.read_text(), re.MULTILINE | re.DOTALL)
    assert len(examples) == 10
    for text in examples:
        read_route(await answer(rules, text))


async def test_a_derivation_that_fails_does_not_end_the_rule(rules: RulePlugin) -> None:
    async with rules.open('{ drv, ... }: if drv.pname == "bad" then throw "no" else { }') as ask:
        with pytest.raises(RuleError):
            await ask(drv("bad-1", "bad"))
        assert await ask(drv()) == {}


@pytest.mark.parametrize(
    "text",
    [
        "{ ... }: builtins.readFile /etc/passwd",
        '{ ... }: builtins.readFile "/etc/passwd"',
        "{ ... }: import /etc/nixos",
        "{ ... }: <nixpkgs>",
        '{ ... }: builtins.fetchurl "https://example.invalid/x"',
        '{ ... }: builtins.fetchurl { url = "http://127.0.0.1:1/x"; sha256 = builtins.hashString "sha256" ""; }',
        '{ ... }: builtins.fetchTarball { url = "http://127.0.0.1:1/x"; sha256 = builtins.hashString "sha256" ""; }',
        '{ ... }: "${derivation { name = "x"; builder = "x"; system = "x"; }}"',
        '{ ... }: import (derivation { name = "x"; builder = "x"; system = "x"; })',
        '{ ... }: "${builtins.toFile "x" "y"}"',
    ],
)
async def test_a_rule_reaches_nothing_but_lib(rules: RulePlugin, text: str) -> None:
    with pytest.raises(RuleError, match=r"forbidden|pure evaluation|not supported"):
        await answer(rules, text)


async def test_a_rule_sees_no_environment_and_no_clock(rules: RulePlugin, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SECRET", "swordfish")
    assert await answer(rules, '{ ... }: [ (builtins.getEnv "SECRET") (builtins ? currentTime) ]') == ["", False]


async def test_a_rule_with_no_end_stops_when_it_is_cancelled(rules: RulePlugin) -> None:
    began = time.monotonic()
    with anyio.move_on_after(0.3) as limit:
        await answer(rules, SPINS)
    assert limit.cancelled_caught
    assert time.monotonic() - began < 3
    await _every_evaluator_ends()


async def test_a_cancel_while_a_rule_opens_leaves_nothing_behind(rules: RulePlugin) -> None:
    for step in range(20):
        with anyio.move_on_after(step / 1000):
            await answer(rules, "{ ... }: { }")
    await _every_evaluator_ends()
    assert await answer(rules, "{ ... }: { }") == {}


async def ask_once(ask: Ask) -> None:
    await ask(drv())


async def test_rules_run_at_once(rules: RulePlugin) -> None:
    """Each has a thread of its own, so one with no end holds up no other."""
    async with rules.open(SPINS) as spins, anyio.create_task_group() as tasks:
        tasks.start_soon(ask_once, spins)
        with anyio.fail_after(5):
            for _ in range(10):
                assert await answer(rules, "{ ... }: { }") == {}
        tasks.cancel_scope.cancel()


async def test_the_event_loop_goes_on_while_a_rule_works(rules: RulePlugin) -> None:
    """The collector stops every thread. 32 ms were measured with 1 GiB kept; the limit has room for a busy host."""
    longest = 0.0

    async def tick() -> None:
        nonlocal longest
        while True:
            began = time.perf_counter()
            await anyio.sleep(0.002)
            longest = max(longest, time.perf_counter() - began)

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(tick)
        assert await answer(rules, KEEPS_A_GIBIBYTE) == 200
        tasks.cancel_scope.cancel()
    assert longest < 1


async def test_a_large_rule_gives_its_memory_back(rules: RulePlugin) -> None:
    """At the latest when the next rules close. The collector takes any word on a stack for a pointer, so one that is left
    there can keep a part of the heap: 620 MB, once in about 60 runs, on a busy machine."""
    async with rules.open(KEEPS_A_GIBIBYTE) as ask:
        await ask(drv())
        assert _mapped() > KEPT_HEAP
    for _ in range(3):
        if _mapped() <= KEPT_HEAP:
            break
        await answer(rules, "{ ... }: { }")
    assert _mapped() <= KEPT_HEAP


async def _every_evaluator_ends() -> None:
    """The last callback of a cancelled call holds a value, and comes from the call's thread: late on a busy host.

    Nothing says that it ran, so this asks again. One that stays is a leak, and the limit fails the test.
    """
    with anyio.fail_after(10):
        while _evaluators():
            await anyio.sleep(0.01)


def _evaluators() -> int:
    gc.collect()  # a failed test before this one keeps its frames, and each frame its values
    alive: int = huggorm.gc_stats()["live_eval_states"]
    return alive


def _mapped() -> int:
    held: dict[str, int] = huggorm.gc_stats()
    return held["heap_size"] - held["unmapped_bytes"]


def settings(options: dict[str, object]) -> PynixdSettings:
    return PynixdSettings.model_validate({"rules": {"plugin": {"factory": "pynixd_nel:Nel", "options": options}}})


async def test_pynixd_asks_it_as_its_plugin() -> None:
    """The part of pynixd that opens, asks and closes, with the real plugin."""
    chosen = rule_plugin(settings({}))
    assert chosen is not None
    rule = RequestRule(
        chosen.load(None),
        Rule("pynixd-rule", '{ drv, ... }: if drv.pname == "hello" then { } else { pool.nmae = "big"; }'),
    )
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(rule.run)
        assert (await rule.route(drv("hello-2.12", "hello"))).pool is None
        with pytest.raises(RouteError, match=r"pool\.nmae"):
            await rule.route(drv())
        rule.close()


@pytest.mark.parametrize("options", [{"lib": "/nowhere"}, {"lib": 3}, {"libb": "/nix"}])
def test_wrong_options_are_refused(options: dict[str, object]) -> None:
    """Before pynixd runs for a wrong one, and at its start for a `lib` that is not there."""
    with pytest.raises(ValueError, match="lib"):  # noqa: PT012 -- either call may refuse
        chosen = rule_plugin(settings(options))
        assert chosen is not None
        chosen.load(None)


def test_no_lib_at_all_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYNIXD_NEL_LIB", raising=False)
    with pytest.raises(ValueError, match="lib"):
        Nel(Options())


def test_a_rule_changes_nothing_in_the_process_but_the_stack_limit() -> None:
    """Nix's own programs block signals and set the umask when they start. A child of its own, since this process has the
    plugin already.

    The evaluator raises the soft stack limit to 60 MiB (``EvalState``, ``libexpr/eval.cc``), and a build would inherit it. So the
    build child has to set it back (nixidae/nixidae#2423).
    """
    script = """
import os, resource, signal, sys
import anyio
sys.path[:] = sys.argv[1:]
def state():
    mask = os.umask(0)
    os.umask(mask)
    limits = {each: resource.getrlimit(each) for name in dir(resource) if name.startswith('RLIMIT_')
              and (each := getattr(resource, name)) != resource.RLIMIT_STACK}
    handlers = {each: signal.getsignal(each) for each in signal.valid_signals()}
    return mask, limits, signal.pthread_sigmask(signal.SIG_BLOCK, []), handlers, dict(os.environ), os.getcwd()
before = state()
import pynixd_nel
async def ask():
    async with pynixd_nel.Nel(pynixd_nel.Options()).open("{ client, ... }: { }") as rule:
        from pynixd.routes import ClientFacts, Facts
        assert await rule(Facts.model_construct(drv=None, client=ClientFacts())) == {}
anyio.run(ask)
after = state()
sys.exit(0 if after == before else f"{before}\\n{after}")
"""
    subprocess.run([sys.executable, "-c", script, *sys.path], check=True)
    assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL
