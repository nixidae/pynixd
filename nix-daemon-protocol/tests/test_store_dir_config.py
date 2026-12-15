"""Store paths from content and from a derivation's text, in Nix's words (`store-dir-config.cc`)."""

from __future__ import annotations

import re

import pytest

from nix_daemon_protocol.store_dir_config import make_store_path, parse_store_path_canonical

ANSI = re.compile(r"\x1b\[[0-9;]*m")
BASE = "a" * 32 + "-x"


def _refusal(path: str) -> str:
    with pytest.raises(ValueError, match="is not in the Nix store") as refused:
        parse_store_path_canonical(path)
    return ANSI.sub("", str(refused.value))


def test_a_path_outside_the_store_is_named_whole() -> None:
    assert _refusal(f"/other/{BASE}") == f"path '/other/{BASE}' is not in the Nix store"


def test_a_path_with_no_slash_after_the_store_is_named_whole() -> None:
    """Nix master names the path it was given (`store-dir-config.cc:37`). Nix 2.35 cut the store directory off first
    and named the rest (Lillecarl/nix#444)."""
    assert _refusal(f"/nix/store\0{BASE}") == f"path '/nix/store\0{BASE}' is not in the Nix store"


def test_a_name_of_a_byte_that_is_no_text_is_refused_as_a_name() -> None:
    """A derivation's output name is bytes off the wire. `checkName` refuses it, after the name is hashed."""
    with pytest.raises(ValueError, match="is not a valid store path"):
        make_store_path("output:out", "sha256", bytes(32), "x-\udc80ut", "/nix/store")
