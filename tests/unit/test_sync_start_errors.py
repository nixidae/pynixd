"""Which errors of ``sync_file_range`` fail the native sync of a path (``start_write`` in ``pynixd-native/src/sync.rs``).

ext4 tells some lost data only to the call that started its write, and the ``fsync`` after it succeeds. A seccomp filter
in a process of its own stands for the kernel here: it answers that one call with an errno, and ``fsync`` works.
"""

from __future__ import annotations

import errno
import platform
import subprocess
import sys
from typing import TYPE_CHECKING, Final

import pytest

from tests._conftest.rust import NEEDS_RUST

if TYPE_CHECKING:
    from pathlib import Path

SYNC_FILE_RANGE: Final = {"x86_64": 277, "aarch64": 84}
"""The number of ``sync_file_range`` on each machine."""

CHILD: Final = """
import ctypes, struct, sys
from pathlib import Path
from pynixd_store.add import recursive_sync

number, refused, root = int(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3])
LOAD, JUMP_IF_EQUAL, RETURN = 0x20, 0x15, 0x06
rules = [
    (LOAD, 0, 0, 0),
    (JUMP_IF_EQUAL, 0, 1, number),
    (RETURN, 0, 0, 0x00050000 | refused),
    (RETURN, 0, 0, 0x7FFF0000),
]
code = ctypes.create_string_buffer(b"".join(struct.pack("HBBI", *rule) for rule in rules))
program = ctypes.create_string_buffer(struct.pack("HxxxxxxQ", len(rules), ctypes.addressof(code)))
libc = ctypes.CDLL(None, use_errno=True)
PR_SET_NO_NEW_PRIVS, PR_SET_SECCOMP, FILTER = 38, 22, 2
if libc.prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) or libc.prctl(PR_SET_SECCOMP, FILTER, program, 0, 0):
    raise OSError(ctypes.get_errno(), "no seccomp filter")
try:
    print("synced", *recursive_sync(root))
except OSError as error:
    print("failed", error.errno)
"""


@NEEDS_RUST
@pytest.mark.skipif(sys.platform != "linux", reason="sync_file_range is Linux's")
@pytest.mark.parametrize(
    ("refused", "fails"),
    [
        (errno.EUCLEAN, True),
        (errno.EIO, True),
        (errno.ENOSPC, True),
        (errno.EROFS, True),
        (errno.EINVAL, True),
        (errno.ENOSYS, False),
        (errno.EOPNOTSUPP, False),
        (errno.EPERM, False),
        (errno.ENOMEM, False),
        (errno.EAGAIN, False),
        (errno.EINTR, False),
    ],
    ids=lambda value: errno.errorcode[value] if type(value) is int else None,
)
def test_an_error_at_the_start_of_a_write_fails_the_sync_unless_fsync_repeats_it(
    tmp_path: Path, refused: int, fails: bool
) -> None:
    root = tmp_path / "out"
    root.mkdir()
    for name in ("a", "b", "c"):
        (root / name).write_text(name)

    number = SYNC_FILE_RANGE[platform.machine()]
    done = subprocess.run(
        [sys.executable, "-c", CHILD, str(number), str(refused), str(root)], capture_output=True, text=True, check=False
    )

    assert done.stdout.split() == (["failed", str(refused)] if fails else ["synced", "3", "1"]), done.stderr
