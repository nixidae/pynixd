"""NAR restore at the root against `src/libutil-tests/source-accessor.cc` (nixidae/nixidae#1693).

`RestoreSink` is `nar_fs.restore_path`. A NAR whose root is a regular file or a symlink restores to that file or
symlink at the destination itself. The other cases test `FSSourceAccessor`, the evaluator's and the fetchers' view of
a directory, which pynixd has none of.
"""

from __future__ import annotations

import io
import os
from pathlib import Path

import pytest

from pynixd_store.nar_fs import dump_path, restore_path
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/source-accessor.cc"

PORTED = {
    "FSSourceAccessorTest.RestoreSinkRegularFileAtRoot",
    "FSSourceAccessorTest.RestoreSinkSymlinkAtRoot",
    "RestoreSinkForPath.rejectsRoot",
}

ACCESSOR = "`FSSourceAccessor` is the evaluator's and the fetchers' view of a directory; pynixd has none"

NOT_PORTED: dict[str, str] = {
    "FSSourceAccessorTest.works": ACCESSOR,
    "FSSourceAccessorTest.invalidateCacheDropsStaleDirFds": ACCESSOR,
    "FSSourceAccessorTest.relativeRoot": ACCESSOR,
    "FSSourceAccessorTest.orErrorExisting": ACCESSOR,
    "FSSourceAccessorTest.orErrorMissing": ACCESSOR,
    "FSSourceAccessorTest.orErrorUnsupportedType": ACCESSOR,
    "FSSourceAccessorTest.orErrorOtherError": ACCESSOR,
    "FSSourceAccessorTest.dirFdCacheReanchorsOnIntermediateHit": ACCESSOR,
    "FSSourceAccessorTest.searchOnlyDirectories": ACCESSOR,
    "FSSourceAccessorTest.RestoreSinkTrailingSeparator": (
        "a destination spelled with a trailing separator must be a directory; `restore_path` takes a `pathlib.Path`, "
        "which has no trailing separator"
    ),
}

DATA: dict[str, str | None] = {}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def round_trip(source: Path, dest: Path) -> None:
    restore_path(dest, io.BytesIO(b"".join(dump_path(source))).read)


def test_a_regular_file_at_the_root(tmp_path: Path) -> None:
    (tmp_path / "file").write_bytes(b"root content")
    round_trip(tmp_path / "file", tmp_path / "rootfile")
    assert (tmp_path / "rootfile").read_bytes() == b"root content"


def test_a_symlink_at_the_root(tmp_path: Path) -> None:
    (tmp_path / "link").symlink_to("symlink_target")
    round_trip(tmp_path / "link", tmp_path / "rootlink")
    assert os.readlink(tmp_path / "rootlink") == "symlink_target"


@pytest.mark.parametrize("root", ["/", "//"])
@pytest.mark.parametrize("kind", ["directory", "file", "symlink"])
def test_a_restore_to_the_root_directory_is_refused(tmp_path: Path, root: str, kind: str) -> None:
    """`RestoreSinkForPath.rejectsRoot`: the root always exists, and a restore only makes new entries."""
    source = tmp_path / kind
    if kind == "directory":
        source.mkdir()
    elif kind == "file":
        source.write_bytes(b"content")
    else:
        source.symlink_to("target")
    with pytest.raises(FileExistsError):
        round_trip(source, Path(root))
