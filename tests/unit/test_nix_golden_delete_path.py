"""`deletePath` against `src/libutil-tests/unix/file-system.cc` (nixidae/nixidae#1693).

`deletePath` is `collect.delete_path`. A directory whose mode keeps its owner out is made accessible first, unless
the process may empty it as it is (`overrides_directory_modes`); the root suite holds that half
(`tests/root/test_nix_golden_root_delete_path.py`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pynixd_store.collect import delete_path
from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

SOURCE = "libutil-tests/unix/file-system.cc"

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

HAND_PORTED: set[str] = set()

MODES = (0o000, 0o100, 0o400, 0o500, 0o555)
"""The modes of `testDeletePathWithRestrictivePermissions` (`unix/file-system.cc:12`)."""


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@ports("deletePath.restrictiveDirectoryPermissions")
@pytest.mark.parametrize("mode", MODES, ids=oct)
def test_a_directory_with_a_restrictive_mode_is_deleted(tmp_path: Path, mode: int) -> None:
    """`testDeletePathWithRestrictivePermissions`: a directory and its child at the mode, a file in the child."""
    directory = tmp_path / "directory"
    child = directory / "child"
    child.mkdir(parents=True)
    (child / "file").write_bytes(b"contents")
    child.chmod(mode)
    directory.chmod(mode)
    assert delete_path(directory) == len(b"contents")
    assert not directory.exists()
