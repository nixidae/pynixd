"""`pynixd-containerfile`: the builder of a Containerfile derivation. Nix runs it with structured attributes."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

import anyio

from . import layout, sandbox
from .buildah import Buildah
from .buildkit import BuildKit
from .engine import EngineError, Workspace, say
from .request import RequestError, read

if TYPE_CHECKING:
    from collections.abc import Mapping

    from .engine import Engine
    from .request import Request

ENGINES: Final[Mapping[str, Engine]] = MappingProxyType({engine.name: engine for engine in (Buildah(), BuildKit())})


def engine_for(request: Request) -> Engine:
    engine = ENGINES.get(request.engine)
    if engine is None:
        raise RequestError(f"no engine is called '{request.engine}'; these are: {', '.join(sorted(ENGINES))}")
    return engine


def build(request: Request, build_top: Path, environ: Mapping[str, str]) -> None:
    """Set up the sandbox and the workspace, run the engine, and make its output the contract's.

    Only the engine runs on the event loop: the rest is a few system calls and small files, with nothing to wait on.
    """
    engine = engine_for(request)
    sandbox.prepare()
    workspace = Workspace.create(request, build_top, environ)
    say(f"{engine.name} builds {request.containerfile} for {request.platform}; its cache is {workspace.cache}")
    anyio.run(engine.build, request, workspace)
    layout.normalise(request.out, request.tag)


def main() -> None:
    try:
        build(read(Path(os.environ["NIX_ATTRS_JSON_FILE"])), Path(os.environ["NIX_BUILD_TOP"]), dict(os.environ))
    except (RequestError, EngineError, sandbox.SandboxError, layout.LayoutError) as e:
        say(str(e))
        sys.exit(1)


if __name__ == "__main__":
    main()
