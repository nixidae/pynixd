"""A build Nix refuses fails in Nix's words on a store with no daemon.

Nix refuses each of these before the builder runs, or the builder fails at
once. pynixd refuses it the same way, so a store with no daemon needs none
for it. The daemon route, writes included, is the reference.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from tests._conftest.config import NIX_FLOOR_BIN
from tests._conftest.invariants import REFUSED_UPLOAD
from tests._conftest.sides import Side
from tests.conftest import NIX_BIN, run_subproc
from tests.functional.test_local_build_parity import _errors, _serve

if TYPE_CHECKING:
    from pathlib import Path


def _drv(name: str, attrs: str = "") -> str:
    return (
        f'derivation {{ name = "{name}"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f'args = [ "-c" "echo > $out" ]; {attrs} }}'
    )


FIXED = (
    'outputHashMode = "flat"; outputHashAlgo = "sha256"; '
    'outputHash = "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";'
)


def _builtin(name: str, builtin: str, attrs: str) -> str:
    return f'derivation {{ name = "{name}"; system = "builtin"; builder = "builtin:{builtin}"; {attrs} }}'


CASES: dict[str, tuple[str, dict[str, Any], tuple[str, ...]]] = {
    # `makeDerivationBuilder` (`derivation-builder.cc:1760`).
    "no-chroot": (_drv("refused-no-chroot", "__noChroot = true;"), {"sandbox": "true"}, ()),
    # `makeDerivationBuilder` (`derivation-builder.cc:1800`) on a real store; a chroot store sandboxes anyway.
    "uid-range-unsandboxed": (
        _drv("refused-uid-range", 'requiredSystemFeatures = [ "uid-range" ];'),
        {"sandbox": "false", "system_features": ["uid-range"]},
        (),
    ),
    # `setupBuildChroot` (`chroot.cc:52`): no build user with 65536 ids.
    "uid-range-no-users": (
        _drv("refused-uid-range-users", 'requiredSystemFeatures = [ "uid-range" ];'),
        {"sandbox": "true", "system_features": ["uid-range"]},
        (),
    ),
    # `startDaemon` (`derivation-builder.cc:787`).
    "recursive-nix": (
        _drv("refused-recursive", 'requiredSystemFeatures = [ "recursive-nix" ];'),
        {"system_features": ["recursive-nix"], "experimental_features": ["nix-command"]},
        (),
    ),
    # `runChild` finds no such entry in `builtinBuilders` (`derivation-builder.cc:1007`).
    "unknown-builtin": (
        'derivation { name = "refused-builtin"; system = builtins.currentSystem; builder = "builtin:no-such"; }',
        {},
        (),
    ),
    # The store reads the derivation without the feature (`derivations.cc:325`).
    "floating-without-ca": (
        _drv("refused-floating", 'outputHashMode = "recursive"; outputHashAlgo = "sha256"; __contentAddressed = true;'),
        {"experimental_features": ["nix-command"]},
        ("--extra-experimental-features", "ca-derivations"),
    ),
    # `derivationOptionsFromStructuredAttrs` (`derivation-options.cc:334`, `:339`) and `parseSingleDerivedPath`.
    "export-odd": (_drv("refused-export-odd", 'exportReferencesGraph = "a";'), {}, ()),
    "export-name": (_drv("refused-export-name", 'exportReferencesGraph = [ "1bad" "/nix/store/x" ];'), {}, ()),
    "export-path": (_drv("refused-export-path", 'exportReferencesGraph = [ "a" "/tmp" ];'), {}, ()),
    # A builtin reads `env`, which holds no structured attribute (`derivations.cc:1031`).
    "fetchurl-no-url": (_builtin("refused-fetch-no-url", "fetchurl", FIXED), {}, ()),
    "fetchurl-structured": (
        _builtin("refused-fetch-sa", "fetchurl", f'{FIXED} url = "file:///nowhere"; __structuredAttrs = true;'),
        {},
        (),
    ),
    "buildenv-structured": (
        _builtin("refused-env-sa", "buildenv", 'derivations = [ ]; manifest = ""; __structuredAttrs = true;'),
        {},
        (),
    ),
    "unpack-channel-structured": (
        _builtin(
            "refused-channel-sa", "unpack-channel", 'channelName = "c"; src = "/nowhere"; __structuredAttrs = true;'
        ),
        {},
        (),
    ),
    # A builtin with no `out` (`builtins/fetchurl.cc:24`, `ctx.outputs.at("out")` in the other two).
    "fetchurl-no-out": (
        _builtin("refused-fetch-no-out", "fetchurl", 'outputs = [ "bin" ]; url = "file:///x";'),
        {},
        (),
    ),
    "buildenv-no-out": (
        _builtin("refused-env-no-out", "buildenv", 'outputs = [ "bin" ]; derivations = [ ]; manifest = "";'),
        {},
        (),
    ),
    "unpack-channel-no-out": (
        _builtin("refused-channel-no-out", "unpack-channel", 'outputs = [ "bin" ]; channelName = "c"; src = "/x";'),
        {},
        (),
    ),
    # The builtin makes `out` alone, and the build fails on the other output.
    "buildenv-extra-output": (
        _builtin("refused-env-extra", "buildenv", 'outputs = [ "out" "dev" ]; derivations = [ ]; manifest = "";'),
        {},
        (),
    ),
    # `DerivationGoal::haveDerivation` (`derivation-goal.cc:113`): a check needs valid outputs.
    "check-unbuilt": (_drv("refused-check"), {}, ("--rebuild",)),
    "check-floating-unbuilt": (
        _drv(
            "refused-check-floating",
            'outputHashMode = "recursive"; outputHashAlgo = "sha256"; __contentAddressed = true;',
        ),
        {"experimental_features": ["nix-command", "ca-derivations"]},
        ("--rebuild", "--extra-experimental-features", "ca-derivations"),
    ),
    "impure-without-feature": (
        _drv("refused-impure", "__impure = true;"),
        {"experimental_features": ["nix-command"]},
        ("--extra-experimental-features", "impure-derivations ca-derivations"),
    ),
}


BUILDS: dict[str, tuple[str, dict[str, Any], tuple[str, ...]]] = {
    # A repair of a floating output with no realisation builds it (`derivation-goal.cc:71`).
    "repair-floating-unbuilt": (
        _drv(
            "built-repair-floating",
            'outputHashMode = "recursive"; outputHashAlgo = "sha256"; __contentAddressed = true;',
        ),
        {"experimental_features": ["nix-command", "ca-derivations"]},
        ("--repair", "--extra-experimental-features", "ca-derivations"),
    ),
}
"""Builds Nix runs, and a store with no daemon must run too."""


async def _refused(tmp_path: Path, route: Side, case: str) -> tuple[int, list[str]]:
    expr, settings, flags = CASES[case] if case in CASES else BUILDS[case]
    spec_args: dict[str, Any] = {"managed": True} if route is Side.pynixd else {}
    serve = tmp_path / case
    serve.mkdir(exist_ok=True)
    # Nix 2.36 reads `exportReferencesGraph` while it evaluates, so only an older client asks a store for such a build.
    client = NIX_FLOOR_BIN if case in RAW_DAEMON else NIX_BIN
    if client is None:
        pytest.skip("NIX_FLOOR_BIN names no Nix 2.34")
    # `NIX_CONFIG` holds `extra-experimental-features`; only a file can take a feature of the guest's away.
    async with _serve(serve, route, settings=settings, config_file=True, **spec_args) as (url, _root):
        rc, _out, err, _both = await run_subproc(
            [client, "build", "--store", url, "--impure", "--no-link", *flags, "--expr", expr],
            expected_retcode=None,
        )
    return rc, _errors(err) if "error:" in err else [err]


@pytest.mark.parametrize("case", sorted(CASES))
@REFUSED_UPLOAD
async def test_a_build_nix_refuses_fails_in_nix_words_with_no_daemon(tmp_path: Path, case: str) -> None:
    there = await _refused(tmp_path, Side.daemon, case)
    here = await _refused(tmp_path, Side.pynixd, case)

    assert there[0] != 0, there
    if case in UNPROVEN:
        # The `NIX-DEFECT` at `BUILT_FEATURES`: Nix advertises the feature and its builder fails.
        assert there[1] == [f"error: {UNPROVEN[case]}"], there
        assert here[0] == there[0], here
        assert here[1][1:3] == ["       Reason: missing system features", "       Required features: {uid-range}"]
        assert "uid-range" not in here[1][3], here
        return
    assert here == there
    if case in RAW_DAEMON:
        # Both arms ask pynixd's QueryMissing, so the reference is what a raw nix-daemon 2.35.3 printed.
        lines = here[1]
        assert (lines[0], lines[1].split("'")[0], lines[-1]) == (
            "error:",
            "       … while parsing derivation ",
            f"       error: {RAW_DAEMON[case]}",
        ), lines


@pytest.mark.parametrize("case", sorted(BUILDS))
async def test_a_build_nix_runs_builds_with_no_daemon(tmp_path: Path, case: str) -> None:
    there = await _refused(tmp_path, Side.daemon, case)
    here = await _refused(tmp_path, Side.pynixd, case)

    assert there[0] == 0, there
    assert here == there


UNPROVEN = {
    # A chroot store always sandboxes, so both reach `setupBuildChroot` (`chroot.cc:52`).
    "uid-range-unsandboxed": "feature 'uid-range' requires the setting 'auto-allocate-uids' to be enabled",
    "uid-range-no-users": "feature 'uid-range' requires the setting 'auto-allocate-uids' to be enabled",
}
"""What Nix's builder says of a feature pynixd's probe did not prove: pynixd refuses at placement."""

RAW_DAEMON = {
    "export-odd": "odd number of tokens in 'exportReferencesGraph': 'a'",
    "export-name": "invalid file name '1bad' in 'exportReferencesGraph'",
    "export-path": "path '/tmp' is not in the Nix store",
}
