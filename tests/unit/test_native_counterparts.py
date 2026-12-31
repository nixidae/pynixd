"""pynixd runs without its own Rust: each function of ``pynixd_native`` has a Python counterpart (maintainer, 2026-12-31)."""

from __future__ import annotations

import importlib
import types

import pytest

from pynixd_store import native
from tests._conftest.rust import NEEDS_RUST

COUNTERPARTS = {
    "canonicalise_tree": "pynixd_store.add:canonicalise",
    "link_names": "pynixd_store.optimise:link_name",
    "nar_hash": "pynixd_store.nar_fs:dump_path",
    "NarDump": "pynixd_store.nar_fs:dump_path",
    "NarUnpack": "pynixd_store.nar_fs:restore_path",
    "scan_references": "pynixd_store.builder.refscan:RefScanner",
    "sync_tree": "pynixd_store.add:recursive_sync",
}
"""What runs in place of each when :data:`pynixd_store.native.module` is ``None``. ``test_native_*.py`` and ``test_optimise_tree.py`` compare the
two."""


@NEEDS_RUST
def test_each_function_in_rust_has_one_in_python() -> None:
    built = native.module
    assert built is not None, "the extension is not built"
    public = {
        name
        for name in dir(built)
        if not name.startswith("_")
        and callable(getattr(built, name))
        and not (isinstance(getattr(built, name), type) and issubclass(getattr(built, name), Exception))
    }
    assert public == COUNTERPARTS.keys(), "write the Python path first, and a test that compares the two"


@pytest.mark.parametrize("where", sorted(set(COUNTERPARTS.values())))
def test_the_counterpart_is_python(where: str) -> None:
    module, _, name = where.partition(":")
    assert isinstance(getattr(importlib.import_module(module), name), types.FunctionType | type)
