"""An async generator closes the generator it loops over: `async with contextlib.aclosing(gen()) as it`.

`async for x in gen():` inside an async generator does not close `gen()` when the outer one is closed: the
loop finalizes it at garbage collection, and its `finally` runs at a later turn of the loop. In
nixidae/nixidae#1679 that let a half-read connection go back to its pool as clean. nixidae/nixidae#1604.

The scan sees a call in the loop head only; the `late-asyncgen` invariant (`tests/_conftest/invariants.py`)
sees every case a test runs.
"""

from __future__ import annotations

import ast
from pathlib import Path

import nix_daemon_protocol
import pynixd
import pynixd_store

ROOTS = tuple(Path(module.__file__ or "").resolve().parent for module in (pynixd, pynixd_store, nix_daemon_protocol))

ALLOWED: dict[tuple[str, str], str] = {
    ("pynixd/store/http_binary_cache.py", "HTTPBinaryCacheStore.stream_nar: response.content.iter_chunked"): (
        "aiohttp's `AsyncStreamIterator`, not a generator: it holds no `finally` and has no `aclose`"
    ),
}


def _is_async_generator(func: ast.AsyncFunctionDef) -> bool:
    def walk(node: ast.AST) -> bool:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda | ast.ClassDef):
                continue
            if isinstance(child, ast.Yield | ast.YieldFrom) or walk(child):
                return True
        return False

    return walk(func)


def unclosed_loops(source: str) -> set[str]:
    """`<qualified name>: <called>` for each `async for` over a call in an async generator of *source*."""
    found: set[str] = set()

    def visit(node: ast.AST, prefix: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                visit(child, f"{prefix}{child.name}.")
            elif isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                name = f"{prefix}{child.name}"
                if isinstance(child, ast.AsyncFunctionDef) and _is_async_generator(child):
                    found.update(
                        f"{name}: {ast.unparse(node.iter.func)}"
                        for node in _own_nodes(child)
                        if isinstance(node, ast.AsyncFor) and isinstance(node.iter, ast.Call)
                    )
                visit(child, f"{name}.")

    visit(ast.parse(source), "")
    return found


def _own_nodes(func: ast.AST) -> list[ast.AST]:
    """The nodes of *func*, without those of a function or class nested in it."""
    out: list[ast.AST] = []
    for child in ast.iter_child_nodes(func):
        if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda | ast.ClassDef):
            continue
        out.append(child)
        out.extend(_own_nodes(child))
    return out


def _found() -> set[tuple[str, str]]:
    return {
        (f"{root.name}/{path.relative_to(root)}", name)
        for root in ROOTS
        for path in root.rglob("*.py")
        for name in unclosed_loops(path.read_text())
    }


def test_the_scanner_finds_a_loop_over_a_call_in_a_generator() -> None:
    source = "class S:\n    async def read(self):\n        async for x in inner():\n            yield x\n"
    assert unclosed_loops(source) == {"S.read: inner"}


def test_the_scanner_passes_a_closed_loop_and_a_plain_coroutine() -> None:
    closed = (
        "async def read():\n"
        "    async with contextlib.aclosing(inner()) as it:\n"
        "        async for x in it:\n"
        "            yield x\n"
    )
    plain = "async def total():\n    async for x in inner():\n        pass\n"
    nested = "async def outer():\n    async def g():\n        yield 1\n    async for x in inner():\n        pass\n"
    assert unclosed_loops(closed + plain + nested) == set()


def test_the_scanner_reads_the_source_tree() -> None:
    """The runner may work in a store copy; a scan that found nothing proves nothing."""
    assert sum(1 for root in ROOTS for _ in root.rglob("*.py")) > 100


def test_every_async_generator_closes_what_it_loops_over() -> None:
    found = _found()
    unclosed = sorted(found - ALLOWED.keys())
    assert not unclosed, f"wrap the call, `async with contextlib.aclosing(gen()) as it`: {unclosed}"
    stale = sorted(ALLOWED.keys() - found)
    assert not stale, f"stale entries, whose loop is gone: {stale}"
