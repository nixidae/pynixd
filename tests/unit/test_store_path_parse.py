"""Store paths that pynixd read otherwise than Nix, each found by `tests/client/test_parse_store_path.py`.

The comparison there runs Nix's `StorePath` and `parseStorePath` through huggorm. These cases hold each fix without
huggorm.
"""

from __future__ import annotations

import re

import pytest

from nix_daemon_protocol.store_path import StorePath, check_base

_ANSI = re.compile(r"\x1b\[[0-9;]*m")
HASH = "0" * 32


def refusal(path: str) -> str:
    with pytest.raises(ValueError, match=r".") as caught:
        StorePath.in_store(path, "/nix/store")
    return _ANSI.sub("", str(caught.value))


def test_a_relative_path_is_quoted_as_nix_quotes_a_path() -> None:
    """`canonPath` names the path with `PathFmt` (`file-system.cc`): double quotes."""
    assert refusal(f"nix/store/{HASH}-x") == f'not an absolute path: "nix/store/{HASH}-x"'


def test_a_path_of_another_store_is_quoted_as_nix_quotes_a_path() -> None:
    """`parseStorePath` (`store-dir-config.cc:30`) names the canonical path with `PathFmt`."""
    assert refusal(f"/gnu//store/{HASH}-x") == f'path "/gnu/store/{HASH}-x" is not in the Nix store'


def test_a_name_is_measured_in_bytes() -> None:
    """`checkName` (`path.cc:12`) compares `size()`: 106 two-byte characters pass `len` and fail Nix, and the
    illegal character comes after the length check."""
    name = "é" * 106
    with pytest.raises(ValueError, match="must be no longer than"):
        check_base(f"{HASH}-{name}")
