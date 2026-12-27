"""What a derivation keeps of its own text (nixidae/nixidae#2319) is what a derivation that keeps nothing answers.

Every change here comes after the values were read, so a value that outlived its source would answer for the old text.
"""

from __future__ import annotations

import json
import threading
from typing import TYPE_CHECKING, Any

import pytest

from nix_daemon_protocol.basic_derivation import BasicDerivation, bool_attr
from nix_daemon_protocol.derivation_env import (
    INLINE_CHARS,
    STRUCTURED_ATTRS,
    DerivationEnv,
    off_loop,
    structured_attrs,
    with_required_features,
)
from nix_daemon_protocol.derivation_output import DerivationOutput
from pynixd.goals.resolution import canonical_derivation, downstream_placeholder, resolve_derivation
from pynixd_store.build_stats import identity_of
from pynixd_store.builder.env import builder_attrs, structured_attrs_reason
from pynixd_store.builder.outputs import discarded_references, output_checks
from pynixd_store.drv_hash import basic_output_hashes
from pynixd_store.drv_parser import ChildMapNode, Derivation, from_basic_derivation, outline, parse_drv
from pynixd_store.store_path import DrvOutput, StorePath

if TYPE_CHECKING:
    from collections.abc import Callable

DEP = StorePath("/nix/store/" + "a" * 32 + "-dep.drv")
DEP_OUT = StorePath("/nix/store/" + "b" * 32 + "-dep")
SRC = StorePath("/nix/store/" + "c" * 32 + "-src")
TOP = StorePath("/nix/store/" + "d" * 32 + "-top.drv")


def _json(**attrs: object) -> str:
    return json.dumps({"name": "top", **attrs}, sort_keys=True, separators=(",", ":"))


def _deferred(**attrs: object) -> Derivation:
    """A derivation whose ``__json`` names an output of :data:`DEP` that no one knows yet."""
    text = _json(dep=downstream_placeholder(DEP, "out"), requiredSystemFeatures=["kvm"], **attrs)
    return Derivation(
        outputs=[DrvOutput(hash_algo="", hash_value="", output_name="out", path="")],
        input_drvs={DEP: ["out"]},
        platform="x86_64-linux",
        builder="/bin/sh",
        args=["-c", "true"],
        env={STRUCTURED_ATTRS: text, "out": ""},
    )


def _fresh(drv: Derivation) -> Derivation:
    """*drv* with nothing kept: read again from its own text."""
    return parse_drv(drv.unparse())


def _ask(drv: BasicDerivation) -> tuple[object, ...]:
    """Everything a build asks of a derivation's environment."""
    return (
        drv.required_system_features,
        drv.build_local,
        bool_attr(drv.env, "allowSubstitutes", default=True),
        identity_of(drv),
        structured_attrs_reason(drv.env),
        output_checks(drv.env),
        discarded_references(drv.env),
        from_basic_derivation(drv).hash_derivation_modulo(),
        from_basic_derivation(drv).hash_derivation_modulo(mask_outputs=False),
    )


def _ask_fresh(drv: BasicDerivation) -> tuple[object, ...]:
    return _ask(outline(_fresh(from_basic_derivation(drv))))


def test_a_value_is_computed_once_for_equal_sources() -> None:
    env = DerivationEnv({"a": "1"})
    calls: list[object] = []

    def ask(source: object) -> int:
        def compute() -> int:
            calls.append(source)
            return len(calls)

        return env.once("n", source, compute)

    assert [ask("x"), ask("x"), ask("y"), ask("x")] == [1, 1, 2, 3]


def test_a_failed_read_keeps_nothing() -> None:
    env = DerivationEnv({STRUCTURED_ATTRS: "[1]"})
    assert structured_attrs(env) is None
    env[STRUCTURED_ATTRS] = _json(requiredSystemFeatures=["kvm"])
    found = structured_attrs(env)
    assert found is not None
    assert found.get("requiredSystemFeatures") == ["kvm"]


def test_an_attribute_that_is_not_kept_is_an_error_and_not_an_absence() -> None:
    attrs = structured_attrs({STRUCTURED_ATTRS: _json(text="x")})
    assert attrs is not None
    assert attrs.names == ("name", "text")
    with pytest.raises(KeyError, match="KEPT_ATTRS"):
        attrs.get("text")


def _set_output(drv: Derivation) -> None:
    drv.outputs[0] = DrvOutput(hash_algo="r:sha256", hash_value="", output_name="out", path="")


def _set_builder(drv: Derivation) -> None:
    drv.builder = "/bin/other"


def _set_platform(drv: Derivation) -> None:
    drv.platform = "aarch64-linux"


CHANGES: dict[str, Callable[[Derivation], object]] = {
    "__json": lambda drv: drv.env.update({STRUCTURED_ATTRS: _json(requiredSystemFeatures=["big-parallel"])}),
    "a variable": lambda drv: drv.env.update({"more": "1"}),
    "a variable gone": lambda drv: drv.env.pop("out"),
    "an argument": lambda drv: drv.args.append("more"),
    "a source": lambda drv: drv.input_srcs.add(SRC),
    "an input's outputs": lambda drv: drv.input_drvs[DEP].insert(0, "dev"),
    "a dynamic input": lambda drv: drv.dynamic_input_drvs.update(
        {TOP: ChildMapNode(children={"out": ChildMapNode(outputs=["out"])})}
    ),
    "an output": _set_output,
    "the builder": _set_builder,
    "the platform": _set_platform,
}


@pytest.mark.parametrize("mask_outputs", [True, False])
@pytest.mark.parametrize("change", CHANGES.values(), ids=CHANGES)
def test_a_changed_derivation_keeps_no_old_answer(
    change: Callable[[Derivation], object], *, mask_outputs: bool
) -> None:
    drv = _deferred()
    before = drv.hash_derivation_modulo(mask_outputs), drv.required_system_features
    change(drv)
    fresh = _fresh(drv)
    assert drv.hash_derivation_modulo(mask_outputs) == fresh.hash_derivation_modulo(mask_outputs)
    assert drv.hash_derivation_modulo(mask_outputs) != before[0]
    assert drv.required_system_features == fresh.required_system_features


def test_a_change_of_an_output_path_changes_the_unmasked_hash_alone() -> None:
    drv = _deferred()
    masked, unmasked = drv.hash_derivation_modulo(), drv.hash_derivation_modulo(mask_outputs=False)
    drv.outputs[0] = DrvOutput(hash_algo="", hash_value="", output_name="out", path=str(DEP_OUT))
    drv.env["out"] = str(DEP_OUT)
    assert drv.hash_derivation_modulo() == masked == _fresh(drv).hash_derivation_modulo()
    assert drv.hash_derivation_modulo(mask_outputs=False) == _fresh(drv).hash_derivation_modulo(mask_outputs=False)
    assert drv.hash_derivation_modulo(mask_outputs=False) != unmasked


def test_a_hash_with_other_inputs_is_another_hash() -> None:
    drv = _deferred()
    one, other = ({digest * 64: ["out"]} for digest in "12")
    assert drv.hash_derivation_modulo(True, one) != drv.hash_derivation_modulo(True, other)
    assert drv.hash_derivation_modulo(True, one) == _fresh(drv).hash_derivation_modulo(True, one)


def test_a_resolved_derivation_answers_for_its_own_text() -> None:
    """The features are read from the resolved ``__json``, and the hash from the resolved derivation."""
    parsed = _deferred(outputChecks={"out": {"maxSize": 1}}, unsafeDiscardReferences={"out": True})
    _ask(outline(parsed))
    resolved = resolve_derivation(parsed, TOP, {(DEP, "out"): DEP_OUT})
    assert str(DEP_OUT) in resolved.env[STRUCTURED_ATTRS]
    assert resolved.outputs["out"].path, "the deferred output has its path"
    assert _ask(resolved) == _ask_fresh(resolved)
    assert parsed.hash_derivation_modulo() == _fresh(parsed).hash_derivation_modulo()


def test_a_resolved_derivation_that_changes_no_text_reads_nothing_again(monkeypatch: pytest.MonkeyPatch) -> None:
    parsed = _fresh(_deferred())
    parsed.env[STRUCTURED_ATTRS] = _json(requiredSystemFeatures=["kvm"])
    assert parsed.required_system_features == {"kvm"}

    def refuse(_text: str) -> None:
        raise AssertionError("read again")

    monkeypatch.setattr("nix_daemon_protocol.derivation_env.read_structured_attrs", refuse)
    resolved = resolve_derivation(parsed, TOP, {(DEP, "out"): DEP_OUT})
    assert resolved.required_system_features == outline(parsed).required_system_features == {"kvm"}


def test_a_resolved_derivation_does_not_keep_the_original_text_alive() -> None:
    parsed = _deferred()
    parsed.outputs[0] = DrvOutput(hash_algo="r:sha256", hash_value="", output_name="out", path="")
    _ask(outline(parsed))
    parsed.hash_derivation_modulo()
    resolved = resolve_derivation(parsed, TOP, {(DEP, "out"): DEP_OUT})
    old = parsed.env[STRUCTURED_ATTRS]
    assert isinstance(resolved.env, DerivationEnv)
    assert old != resolved.env[STRUCTURED_ATTRS]
    assert old not in repr(resolved.env._kept)


def test_new_features_replace_the_old_ones_and_free_their_text() -> None:
    drv = outline(_deferred())
    _ask(drv)
    drv.set_required_system_features({"b", "a"})
    assert drv.required_system_features == {"a", "b"}
    assert isinstance(drv.env, DerivationEnv)
    assert _ask(drv) == _ask_fresh(drv)


async def test_a_canonical_derivation_hashes_its_own_outputs() -> None:
    digest = "0" * 64
    drv = BasicDerivation(
        outputs={"out": DerivationOutput(path=str(SRC), method="sha256", hash_digest=digest)},
        platform="x86_64-linux",
        builder="/bin/sh",
        env={"out": str(SRC)},
    )
    before = await basic_output_hashes(drv)
    canonical = canonical_derivation(drv, "x")
    assert canonical.outputs["out"].path != str(SRC)
    assert await basic_output_hashes(canonical) == from_basic_derivation(canonical).hash_derivation_modulo() != before


def test_the_builder_keeps_no_attribute_it_does_not_read() -> None:
    env = DerivationEnv({STRUCTURED_ATTRS: _json(text="x" * 1000, preferLocalBuild=True)})
    assert builder_attrs(env) == {"preferLocalBuild": True}


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ('{"a":1.10,"z":{"b":[1e2]}}', '{"a":1.10,"requiredSystemFeatures":["x","y"],"z":{"b":[1e2]}}'),
        ('{"a":"é\\n","requiredSystemFeatures":["old"]}', '{"a":"é\\n","requiredSystemFeatures":["x","y"]}'),
    ],
)
def test_new_features_leave_every_other_value_as_it_was_written(text: str, expected: str) -> None:
    assert with_required_features(text, {"y", "x"}) == expected


@pytest.mark.parametrize(("size", "here"), [(INLINE_CHARS - 1, True), (INLINE_CHARS, False)])
async def test_work_on_a_large_text_leaves_the_event_loop(size: int, *, here: bool) -> None:
    thread: Any = await off_loop(size, threading.get_ident)
    assert (thread == threading.get_ident()) is here
