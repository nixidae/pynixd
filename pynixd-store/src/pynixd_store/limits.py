"""Process resource limits, as every Nix process sets them at start."""

from __future__ import annotations

import contextlib
import resource
from typing import Final

STACK_AT_START: Final = resource.getrlimit(resource.RLIMIT_STACK)[0]
"""The soft stack limit before anything raised it: ``savedStackSize`` (``libutil/current-process.cc:59``).

An evaluator in this process raises the limit to 60 MiB (``ensureStackSizeAtLeast``, ``libexpr/eval.cc:515``), and a
child inherits it. Python 3.14 takes its recursion limit from the C stack, so a build would then answer by the machine
that ran it (nixidae/nixidae#2423).
"""


def set_soft_stack(soft: int) -> None:
    """The soft stack limit of this process and its children, best effort, as Nix's child sets it before ``execve``
    (``libutil/unix/processes.cc:291``)."""
    with contextlib.suppress(ValueError, OSError):  # the hard limit may be lower on another machine
        resource.setrlimit(resource.RLIMIT_STACK, (soft, resource.getrlimit(resource.RLIMIT_STACK)[1]))


def bump_file_limit() -> None:
    """``bumpFileLimit`` (``libmain/shared.cc:130``): the open files soft limit up to the hard one, best effort.

    Every Nix process does it at start, so a build under nix-daemon inherits it. A container's soft limit is
    containerd's 1024 (measured, a build pod), and systemd's default soft limit is 1024 too: the dynhetz daemon ran
    out at that limit under an sg1 deploy (``OSError: [Errno 24] Too many open files``, 2026-11-26).

    Linux only: on darwin Nix raises it to ``kern.maxfilesperproc`` instead, as a hard limit of infinity breaks
    programs that size buffers by it (``shared.cc:139``).
    """
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    # Not `soft < hard`: RLIM_INFINITY is -1 here. The soft limit never exceeds the hard one.
    if soft != hard:
        with contextlib.suppress(ValueError, OSError):  # best effort, as Nix ignores setrlimit's error
            resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
