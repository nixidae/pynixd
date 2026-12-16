"""What a Containerfile derivation asks for: its structured attributes (`.attrs.json`), read into a model."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Mapping

PLATFORMS: Final = {
    "x86_64-linux": "linux/amd64",
    "aarch64-linux": "linux/arm64",
    "i686-linux": "linux/386",
    "armv7l-linux": "linux/arm/v7",
    "riscv64-linux": "linux/riscv64",
    "powerpc64le-linux": "linux/ppc64le",
    "s390x-linux": "linux/s390x",
}
"""The OCI platform of each Nix system an image can be for."""


class RequestError(ValueError):
    """The derivation's attributes do not describe a Containerfile build."""


@dataclass(frozen=True, slots=True)
class Request:
    engine: str
    containerfile: Path
    context: Path
    out: Path
    platform: str
    tag: str
    target: str | None
    build_args: Mapping[str, str]
    bases: Mapping[str, Path]
    """Images from the store, by the name a `FROM` line gives them: an OCI layout each."""
    no_cache: bool
    executables: Mapping[str, Path]
    """The engine's programs, by name: the derivation's closure, not the sandbox's `PATH`."""
    ca_file: Path


def _string(attrs: Mapping[str, object], name: str) -> str:
    value = attrs.get(name)
    if not isinstance(value, str) or not value:
        raise RequestError(f"the attribute '{name}' must be a non-empty string, not {value!r}")
    return value


def _strings(attrs: Mapping[str, object], name: str) -> dict[str, str]:
    value = attrs.get(name, {})
    if not isinstance(value, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in value.items()):
        raise RequestError(f"the attribute '{name}' must map strings to strings, not {value!r}")
    return dict(value)


def parse(attrs: Mapping[str, object]) -> Request:
    """The request in *attrs*, the derivation's structured attributes."""
    outputs = attrs.get("outputs")
    if not isinstance(outputs, dict) or set(outputs) != {"out"} or not isinstance(outputs["out"], str):
        raise RequestError(f"a Containerfile derivation has the one output 'out', not {outputs!r}")
    system = _string(attrs, "system")
    if system not in PLATFORMS:
        raise RequestError(f"no OCI platform is known for the system '{system}'")
    target = attrs.get("target")
    if target is not None and not isinstance(target, str):
        raise RequestError(f"the attribute 'target' must be a string or null, not {target!r}")
    no_cache = attrs.get("noCache", False)
    if not isinstance(no_cache, bool):
        raise RequestError(f"the attribute 'noCache' must be a boolean, not {no_cache!r}")
    return Request(
        engine=_string(attrs, "engine"),
        containerfile=Path(_string(attrs, "containerfile")),
        context=Path(_string(attrs, "context")),
        out=Path(outputs["out"]),
        platform=PLATFORMS[system],
        tag=_string(attrs, "tag"),
        target=target or None,
        build_args=_strings(attrs, "buildArgs"),
        bases={name: Path(path) for name, path in _strings(attrs, "bases").items()},
        no_cache=no_cache,
        executables={name: Path(path) for name, path in _strings(attrs, "executables").items()},
        ca_file=Path(_string(attrs, "caFile")),
    )


def read(path: Path) -> Request:
    """The request in the file `NIX_ATTRS_JSON_FILE` names."""
    attrs = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(attrs, dict):
        raise RequestError(f"{path} holds no object")
    return parse(attrs)
