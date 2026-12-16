from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from pynixd_containerfile.engine import Workspace
from pynixd_containerfile.request import Request, parse

OUT = "/nix/store/0123456789abcdfghijklmnpqrsvwxyz-image"


def attrs(**changes: Any) -> dict[str, Any]:
    """A derivation's structured attributes as `containerfile.build` writes them; *changes* replace keys."""
    base: dict[str, Any] = {
        "engine": "buildah",
        "containerfile": "/nix/store/aaaa-Containerfile",
        "context": "/nix/store/bbbb-context",
        "outputs": {"out": OUT},
        "system": "x86_64-linux",
        "tag": "latest",
        "target": None,
        "buildArgs": {},
        "bases": {},
        "noCache": False,
        "executables": {
            "buildah": "/nix/store/cccc-buildah/bin/buildah",
            "buildkitd": "/nix/store/dddd-buildkit/bin/buildkitd",
            "buildctl": "/nix/store/dddd-buildkit/bin/buildctl",
            "runc": "/nix/store/eeee-runc/bin/runc",
        },
        "caFile": "/nix/store/ffff-cacert/etc/ssl/certs/ca-bundle.crt",
    }
    return {**base, **changes}


@pytest.fixture
def request_() -> Request:
    return parse(attrs())


@pytest.fixture
def workspace(tmp_path: Path) -> Workspace:
    return Workspace(root=tmp_path / "ws", cache=tmp_path / "cache" / "buildah", env={})
