"""The options of Nix's golden derivations as pynixd reads them, `src/libstore-tests/derivation/advanced-attrs.cc`.

Nix parses each `.drv` into one `DerivationOptions`. pynixd has no such object: each reader takes the
environment where it needs it. Each test here asks every reader pynixd has for the value Nix expects.

pynixd reads `impureEnvVars` and `__impureHostDeps` only while it builds (`build_env`, the darwin sandbox),
and this port runs no build. nixidae/nixidae#1693.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.basic_derivation import BasicDerivation, bool_attr
from nix_daemon_protocol.derivation_output import DerivationOutput
from pynixd.goals.query_missing import substitutes_allowed
from pynixd.goals.resolution import downstream_placeholder
from pynixd.system_features import effective_required_features
from pynixd_store.builder import darwin
from pynixd_store.builder.env import export_requests
from pynixd_store.builder.outputs import OutputChecks, output_checks
from pynixd_store.drv_parser import Derivation, parse_drv
from pynixd_store.store_path import StorePath
from tests._conftest.nix_golden import gtest_cases, unit_test_data
from tests._conftest.nix_golden_derivation import comparable, load

if TYPE_CHECKING:
    from collections.abc import Callable

SOURCE = "libstore-tests/derivation/advanced-attrs.cc"

STEMS = [
    "advanced-attributes-defaults",
    "advanced-attributes",
    "advanced-attributes-structured-attrs-defaults",
    "advanced-attributes-structured-attrs",
]
KINDS = ["ia", "ca"]
"""`DerivationAdvancedAttrsTest` reads `data/derivation/ia`, `CaDerivationAdvancedAttrsTest` `data/derivation/ca`."""

NO_JSON = "pynixd has no codec for Nix's derivation or options JSON: it reads the ATerm and the environment"

STORE = "/nix/store"
FOO = f"{STORE}/p0hax2lzvjpfc2gwkk62xdglz0fcqfzn-foo"
FOO_DEV = f"{STORE}/z0rjzy29v9k5qa4nqpykrbzirj7sd43v-foo-dev"
BAR = f"{STORE}/r5cff30838majxk5mp3ip2diffi8vpaj-bar"
BAR_DEV = f"{STORE}/9b61w26b4avv870dw0ymb6rw4r1hzpws-bar-dev"
BAR_DRV_IA = StorePath("vj2i49jm2868j2fmqvxm70vlzmzvgv14-bar.drv")
FOO_DRV_CA = StorePath("j56sf12rxpcv5swr14vsjn5cwm6bj03h-foo.drv")
BAR_DRV_CA = StorePath("qnml92yh97a6fbrs2m5qg5cqlc8vni58-bar.drv")


def placeholders() -> dict[str, str]:
    """`placeholderFoo` and the rest (`advanced-attrs.cc:168`): a CA input's output, as the environment names it."""
    return {
        "foo": downstream_placeholder(FOO_DRV_CA, "out"),
        "foo-dev": downstream_placeholder(FOO_DRV_CA, "dev"),
        "bar": downstream_placeholder(BAR_DRV_CA, "out"),
        "bar-dev": downstream_placeholder(BAR_DRV_CA, "dev"),
    }


def refs(kind: str) -> dict[str, str]:
    """The words the all-set derivations of *kind* name for foo, foo's dev, bar and bar's dev."""
    if kind == "ca":
        return placeholders()
    return {"foo": FOO, "foo-dev": FOO_DEV, "bar": BAR, "bar-dev": BAR_DEV}


@dataclass(frozen=True)
class Options:
    """What Nix expects of one derivation, in the fields pynixd reads."""

    required_features: frozenset[str] = frozenset()
    substitutes: bool = True
    prefer_local: bool = False
    no_chroot: bool = False
    sandbox_profile: str = ""
    local_networking: bool = False
    checks: OutputChecks | dict[str, OutputChecks] = field(default_factory=lambda: OutputChecks(ignore_self_refs=True))
    export: dict[str, list[StorePath]] | None = field(default_factory=dict)
    """`None`: pynixd leaves the graph to the daemon, as a placeholder in it resolves only there."""


def all_set(kind: str, checks: OutputChecks | dict[str, OutputChecks]) -> Options:
    """`advancedAttributes_ia` and the rest (`advanced-attrs.cc:275`)."""
    return Options(
        required_features=frozenset({"rainbow", "uid-range"} | ({"ca-derivations"} if kind == "ca" else set())),
        substitutes=False,
        prefer_local=True,
        no_chroot=True,
        sandbox_profile="sandcastle",
        local_networking=True,
        checks=checks,
        export={"refs1": [StorePath(FOO)], "refs2": [BAR_DRV_IA]} if kind == "ia" else None,
    )


def expected(kind: str, stem: str) -> Options:
    words = refs(kind)
    features = frozenset({"ca-derivations"}) if kind == "ca" else frozenset()
    match stem:
        case "advanced-attributes-defaults":
            return Options(required_features=features)
        case "advanced-attributes-structured-attrs-defaults":
            return Options(required_features=features, checks={})
        case "advanced-attributes":
            return all_set(
                kind,
                OutputChecks(
                    ignore_self_refs=True,
                    allowed_references=frozenset({words["foo"]}),
                    disallowed_references=frozenset({words["bar"], "dev"}),
                    allowed_requisites=frozenset({words["foo-dev"], "bin"}),
                    disallowed_requisites=frozenset({words["bar-dev"]}),
                ),
            )
        case "advanced-attributes-structured-attrs":
            return all_set(
                kind,
                {
                    "out": OutputChecks(
                        allowed_references=frozenset({words["foo"]}),
                        allowed_requisites=frozenset({words["foo-dev"], "bin"}),
                    ),
                    "bin": OutputChecks(
                        disallowed_references=frozenset({words["bar"], "dev"}),
                        disallowed_requisites=frozenset({words["bar-dev"]}),
                    ),
                    "dev": OutputChecks(max_size=789, max_closure_size=5909),
                },
            )
    raise ValueError(stem)


NOT_PORTED: dict[str, str] = {
    **{
        f"TEST_JSON_OPTIONS.{fixture},{kind},{var},{var2}": NO_JSON
        for fixture, kind, var, var2 in [
            ("DerivationAdvancedAttrsTest", "SingleDerivedPath", "defaults", "defaults"),
            ("DerivationAdvancedAttrsTest", "SingleDerivedPath", "all_set", "ia"),
            ("CaDerivationAdvancedAttrsTest", "SingleDerivedPath", "all_set", "ca"),
            (
                "DerivationAdvancedAttrsTest",
                "SingleDerivedPath",
                "structuredAttrs_defaults",
                "structuredAttrs_defaults",
            ),
            ("DerivationAdvancedAttrsTest", "SingleDerivedPath", "structuredAttrs_all_set", "structuredAttrs_ia"),
            ("CaDerivationAdvancedAttrsTest", "SingleDerivedPath", "structuredAttrs_all_set", "structuredAttrs_ca"),
            ("DerivationAdvancedAttrsTest", "StorePath", "defaults", "sp_defaults"),
            ("DerivationAdvancedAttrsTest", "StorePath", "all_set", "sp_all_set"),
            ("DerivationAdvancedAttrsTest", "StorePath", "structuredAttrs_defaults", "sp_structuredAttrs_defaults"),
            ("DerivationAdvancedAttrsTest", "StorePath", "structuredAttrs_all_set", "sp_structuredAttrs_all_set"),
        ]
    },
}
"""Each case of the file with no port here, and why. `TEST_ATERM_JSON` ports `from_aterm`, and pynixd also
writes each `.drv` back; its `from_json` and `to_json` are `NO_JSON`."""

DATA: dict[str, str | None] = {
    **{f"{kind}/{stem}{suffix}": None for kind in KINDS for stem in STEMS for suffix in (".drv", ".json")},
    **{
        f"ia/derivation-options/{name}.json": NO_JSON
        for name in ("defaults", "all_set", "structuredAttrs_defaults", "structuredAttrs_all_set")
    },
    **{f"ca/derivation-options/{name}.json": NO_JSON for name in ("all_set", "structuredAttrs_all_set")},
}
"""The files of `data/derivation` this file reads: `None` for a port, else the reason there is none."""

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def golden(kind: str, name: str) -> str:
    return (unit_test_data(SOURCE) / "derivation" / kind / name).read_text(encoding="utf-8")


def basic(drv: Derivation) -> BasicDerivation:
    """The `BasicDerivation` pynixd places and builds: the outputs and the environment of *drv*."""
    return BasicDerivation(
        outputs={
            o.output_name: DerivationOutput(path=o.path, method=o.hash_algo, hash_digest=o.hash_value)
            for o in drv.outputs
        },
        platform=drv.platform,
        builder=drv.builder,
        args=drv.args,
        env=drv.env,
    )


def test_every_case_is_ported_or_has_a_reason() -> None:
    keys = {c.key for c in gtest_cases(SOURCE)}
    assert keys, "the scan found no case"
    assert sorted(keys - HAND_PORTED - NOT_PORTED.keys()) == []
    assert sorted((HAND_PORTED | NOT_PORTED.keys()) - keys) == [], "an entry names no case of the pinned Nix"
    assert sorted(HAND_PORTED & NOT_PORTED.keys()) == [], "a case is both ported and not"


ATERM_JSON = [
    "TEST_ATERM_JSON.advancedAttributes,advanced-attributes-defaults",
    "TEST_ATERM_JSON.advancedAttributes_defaults,advanced-attributes",
    "TEST_ATERM_JSON.advancedAttributes_structuredAttrs,advanced-attributes-structured-attrs-defaults",
    "TEST_ATERM_JSON.advancedAttributes_structuredAttrs_defaults,advanced-attributes-structured-attrs",
]


@ports(*ATERM_JSON)
@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("stem", STEMS)
def test_pynixd_reads_the_aterm_of_nix(kind: str, stem: str) -> None:
    """`Derivation_*_from_aterm` (`advanced-attrs.cc:130`)."""
    want = load(unit_test_data(SOURCE) / "derivation" / kind / f"{stem}.json")
    assert comparable(parse_drv(golden(kind, f"{stem}.drv"), name=stem)) == comparable(want)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("stem", STEMS)
def test_pynixd_writes_the_aterm_of_nix(kind: str, stem: str) -> None:
    """Nix has no write case here (`advanced-attrs.cc:148`); pynixd writes the bytes it read."""
    assert parse_drv(golden(kind, f"{stem}.drv"), name=stem).serialize() == golden(kind, f"{stem}.drv")


OPTION_CASES = [
    *(f"DerivationAdvancedAttrsBothTest.{name}" for name in (
        "advancedAttributes_defaults",
        "advancedAttributes",
        "advancedAttributes_structuredAttrs_defaults",
        "advancedAttributes_structuredAttrs",
    )),
    *(f"DerivationAdvancedAttrsTest.{name}" for name in (
        "advancedAttributes_defaults",
        "advancedAttributes_ia",
        "advancedAttributes_structuredAttrs_defaults",
        "advancedAttributes_structuredAttrs",
    )),
    *(f"CaDerivationAdvancedAttrsTest.{name}" for name in (
        "advancedAttributes_defaults",
        "advancedAttributes",
        "advancedAttributes_structuredAttrs_defaults",
        "advancedAttributes_structuredAttrs",
    )),
]  # fmt: skip


@ports(*OPTION_CASES)
@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("stem", STEMS)
def test_pynixd_reads_the_options_nix_reads(kind: str, stem: str) -> None:
    """`derivationOptionsFromStructuredAttrs`, `getRequiredSystemFeatures`, `substitutesAllowed`, `useUidRange`."""
    drv = basic(parse_drv(golden(kind, f"{stem}.drv"), name=stem))
    want = expected(kind, stem)
    assert effective_required_features(drv) == want.required_features
    assert ("uid-range" in drv.required_system_features) == ("uid-range" in want.required_features)
    assert substitutes_allowed(parse_drv(golden(kind, f"{stem}.drv"), name=stem), None) == want.substitutes
    assert drv.build_local == want.prefer_local
    assert bool_attr(drv.env, "__noChroot", default=False) == want.no_chroot
    assert darwin.additional_profile(drv.env) == want.sandbox_profile
    assert darwin.allow_local_networking(drv.env) == want.local_networking
    assert output_checks(drv.env) == want.checks
    if want.export is None:
        with pytest.raises(ValueError, match="the path '/"):
            export_requests(drv.env, STORE)
    else:
        assert export_requests(drv.env, STORE) == want.export
