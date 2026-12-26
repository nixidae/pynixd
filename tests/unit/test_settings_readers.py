"""Every setting has a reader: a setting that no code reads gives its operator no error and no effect."""

from __future__ import annotations

import ast
from pathlib import Path

import nix_daemon_protocol
import pynixd
import pynixd.config
import pynixd_store


def declared(source: str) -> set[str]:
    """The annotated fields of each class of *source*, as ``Class.field``."""
    return {
        f"{node.name}.{field.target.id}"
        for node in ast.parse(source).body
        if isinstance(node, ast.ClassDef)
        for field in node.body
        if isinstance(field, ast.AnnAssign) and isinstance(field.target, ast.Name)
    }


def read(source: str) -> set[str]:
    """The names *source* reads: an attribute it loads, and a literal key it gives to ``get``."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        match node:
            case ast.Attribute(attr=name, ctx=ast.Load()):
                found.add(name)
            case ast.Call(func=ast.Attribute(attr="get"), args=[ast.Constant(value=str(name)), *_]):
                found.add(name)
    return found


def test_the_scanner_reads_both_ways() -> None:
    source = """
class Settings(BaseModel):
    used: int = 1
    by_key: int = 2
    set_only: int = 3
    unused: int = 4

def f(s, raw):
    s.set_only = s.used + raw.get("by_key")
"""
    names = read(source)
    unread = {field for field in declared(source) if field.partition(".")[2] not in names}
    assert unread == {"Settings.set_only", "Settings.unused"}


def test_each_setting_has_a_reader() -> None:
    """By name alone: a setting that shares its name with another attribute passes unread."""
    names: set[str] = set()
    for package in (pynixd, pynixd_store, nix_daemon_protocol):
        for path in Path(package.__path__[0]).rglob("*.py"):
            names |= read(path.read_text(encoding="utf-8"))
    fields = declared(Path(pynixd.config.__file__).read_text(encoding="utf-8"))
    assert "PynixdSettings.stores" in fields
    assert sorted(field for field in fields if field.partition(".")[2] not in names) == []
