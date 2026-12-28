"""One build of a large derivation reads and prints it a bounded number of times, and never on the event loop.

easykubenix writes a whole rendered manifest with ``writeText``, so 28 MB in ``__json`` is a normal derivation. A
build that reads it at each question reads it 42 times, and no client gets an answer meanwhile (nixidae/nixidae#2319).

The counts are at the libraries' own functions, by the size of the text: a reader this file does not know still counts.
"""

from __future__ import annotations

import functools
import json
import sys
import threading
from collections import Counter
from typing import TYPE_CHECKING, Any

import msgspec.json

from pynixd_store import drv_parser
from pynixd_store.drv_parser import Derivation
from tests._conftest.sides import Side
from tests.conftest import NIX_BIN, run_subproc
from tests.functional.test_local_build_parity import _serve

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path
    from types import FrameType

    import pytest

LARGE = 300_000

# The shape of easykubenix's: the path of a content-addressed input is not known, so the derivation is resolved and
# its own output is deferred.
MANIFEST = f"""
let
  dep = derivation {{
    name = "large-dep"; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" "echo dep > $out" ];
    __contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";
  }};
in derivation {{
  name = "large-manifest"; system = builtins.currentSystem; builder = "/bin/sh";
  args = [ "-c" "test -s $NIX_ATTRS_JSON_FILE && echo ${{dep}} > ${{builtins.placeholder "out"}}" ];
  __structuredAttrs = true;
  inherit dep;
  text = builtins.concatStringsSep "\\n" (builtins.genList (n: ''{{"kind": "ConfigMap", "n": ${{toString n}}}}'') {LARGE // 30});
}}
"""

LIMITS = Counter(
    # The client's, at its registration. `PARSED` answers its plan, its goal and the resolved one's registration.
    parse_drv=1,
    # msgspec finds the values and builds none: once for the parse, once for the text that resolving it makes, and twice
    # for the builder, to refuse what it cannot reproduce and to write its two files.
    decode=4,
    # The masked hash, once per parsed derivation that needs it, and the text of the resolved derivation.
    # As bytes only: `unparse` makes the whole text a `str`, which can take four bytes a character.
    unparse_bytes=4,
)
"""The large reads and prints of one build. `json` reads and writes a large value in pieces, which do not count here."""

FEATURES = ("--extra-experimental-features", "ca-derivations")


def _callers(frame: FrameType | None) -> str:
    """The names alone: :mod:`traceback` reads the source files, and this runs on the event loop."""
    names: list[str] = []
    while frame is not None and len(names) < 6:
        names.append(frame.f_code.co_name)
        frame = frame.f_back
    return " < ".join(names)


def _count(monkeypatch: pytest.MonkeyPatch, seen: list[tuple[str, bool, str]]) -> None:
    """Record each large read or print in *seen*: what ran, whether on this thread (the loop's), and from where."""
    loop = threading.get_ident()

    def watch(owner: Any, name: str, size: Callable[[tuple[Any, ...], Any], int]) -> None:  # Any: a patched library
        original = getattr(owner, name)

        @functools.wraps(original)
        def counted(*args: Any, **kwargs: Any) -> Any:  # Any: the library's own signature
            result = original(*args, **kwargs)
            if size(args, result) >= LARGE:
                seen.append((name, threading.get_ident() == loop, _callers(sys._getframe(1))))
            return result

        monkeypatch.setattr(owner, name, counted)

    watch(json, "loads", lambda args, _: len(args[0]))
    watch(json, "dumps", lambda _, result: len(result))
    watch(msgspec.json, "decode", lambda args, _: len(args[0]))
    watch(msgspec.json, "encode", lambda _, result: len(result))
    watch(drv_parser, "parse_drv", lambda args, _: len(args[0]))
    watch(Derivation, "unparse", lambda _, result: len(result))
    watch(Derivation, "unparse_bytes", lambda _, result: len(result))


async def test_a_large_derivation_is_read_a_bounded_number_of_times(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _serve(tmp_path, Side.pynixd, experimental_features=("ca-derivations",)) as (url, _root):
        nix = [NIX_BIN, *FEATURES, "--store", url]
        # The instance's own reads are over: only the build is counted.
        seen: list[tuple[str, bool, str]] = []
        _count(monkeypatch, seen)
        _rc, out, _err, _both = await run_subproc(
            [*nix, "build", "--impure", "--no-link", "--print-out-paths", "--expr", MANIFEST]
        )
        _rc, info, _err, _both = await run_subproc([*nix, "path-info", "--json", out.strip()])
    assert out.strip() in info, "the output is registered"

    trace = "\n".join(f"{name} {'LOOP' if on_loop else 'thread'}: {where}" for name, on_loop, where in seen)
    counts = Counter(name for name, _on_loop, _where in seen)
    assert not [entry for entry in seen if entry[1]], f"on the event loop:\n{trace}"
    assert counts <= LIMITS, f"{dict(counts)}:\n{trace}"
