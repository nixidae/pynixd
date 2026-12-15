"""`deletePath` as root against `src/libutil-tests/linux/file-system.cc` (nixidae/nixidae#1693).

`deletePath` is `collect.delete_path`. Each case drops one capability from the effective set of a child process,
as Nix's `ASSERT_EXIT` does, so the suite keeps its own. The child runs `delete_path` and exits 0 on success.
"""

from __future__ import annotations

import os
import subprocess
import sys
from typing import TYPE_CHECKING

import pytest

from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="Nix's `RootDeletePath` cases run as root")

SOURCE = "libutil-tests/linux/file-system.cc"

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

HAND_PORTED: set[str] = set()

CAP_DAC_OVERRIDE = 1
CAP_FOWNER = 3

CHILD = """
import ctypes, os, sys
from pathlib import Path

from pynixd_store.collect import delete_path


class Header(ctypes.Structure):
    _fields_ = [("version", ctypes.c_uint32), ("pid", ctypes.c_int)]


class Data(ctypes.Structure):
    _fields_ = [("effective", ctypes.c_uint32), ("permitted", ctypes.c_uint32), ("inheritable", ctypes.c_uint32)]


def drop_effective(capability: int) -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    header, data = Header(0x20080522, 0), (Data * 2)()
    if libc.capget(ctypes.byref(header), data) != 0:
        sys.exit(f"capget: {os.strerror(ctypes.get_errno())}")
    data[capability // 32].effective &= ~(1 << capability % 32)
    if libc.capset(ctypes.byref(header), data) != 0:
        sys.exit(f"capset: {os.strerror(ctypes.get_errno())}")


capability, directory, check_chmod = int(sys.argv[1]), Path(sys.argv[2]), sys.argv[3] == "1"
drop_effective(capability)
if check_chmod:
    try:
        os.chmod(directory, 0o700)
    except PermissionError:
        pass
    else:
        sys.exit(2)
for mode in ([0o000, 0o100, 0o400, 0o500, 0o555] if sys.argv[4:] else [None]):
    if mode is not None:
        child = directory / "child"
        child.mkdir(parents=True)
        (child / "file").write_bytes(b"contents")
        child.chmod(mode)
        directory.chmod(mode)
    delete_path(directory)
    if directory.exists():
        sys.exit(3)
"""


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def run_child(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-c", CHILD, *args], capture_output=True, text=True, check=False)


@ports("RootDeletePath.withoutDacOverride")
def test_root_without_dac_override_deletes_by_changing_modes(tmp_path: Path) -> None:
    """`testDeletePathWithRestrictivePermissions` with no `CAP_DAC_OVERRIDE`: the modes change, as the owner's."""
    result = run_child(str(CAP_DAC_OVERRIDE), str(tmp_path / "directory"), "0", "modes")
    assert result.returncode == 0, result.stderr


@ports("RootDeletePath.modeChangesDenied")
def test_root_deletes_a_directory_whose_mode_it_cannot_change(tmp_path: Path) -> None:
    """`CAP_DAC_OVERRIDE` allows the delete; without `CAP_FOWNER` the `chmod` of another user's directory fails."""
    directory = tmp_path / "directory"
    directory.mkdir()
    (directory / "file").write_bytes(b"contents")
    directory.chmod(0o000)
    os.chown(directory, 1, 1)
    result = run_child(str(CAP_FOWNER), str(directory), "1")
    assert result.returncode == 0, result.stderr
    assert not directory.exists()
