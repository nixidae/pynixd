"""What a build's processes used, as the helper measured it (nixidae/nixidae#1187).

The helper writes :data:`USAGE_NAME` in the build's top directory after its builder ends; pynixd reads it.
"""

from __future__ import annotations

import json
import sys
from dataclasses import asdict, dataclass, replace
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import resource
    from pathlib import Path

USAGE_NAME = "usage.json"
BLOCK_BYTES = 512
"""Linux counts ``ru_inblock`` and ``ru_oublock`` in 512-byte units (``task_io_get_inblock``, ``task_io_accounting_ops.h``)."""


class UsageSource(StrEnum):
    RUSAGE = "rusage"
    """``wait4`` on the sandbox's pid 1: only what it reaped. Memory is the largest single process."""
    CGROUP = "cgroup"
    """The build's own cgroup (``cgroup.py``): every process, and memory counted together."""


@dataclass(frozen=True)
class UsageSample:
    at_ms: int
    cpu_us: int
    memory_bytes: int
    io_read_bytes: int
    io_write_bytes: int


@dataclass(frozen=True)
class BuildUsage:
    source: UsageSource
    cpu_user_us: int
    cpu_system_us: int
    peak_memory_bytes: int
    io_read_bytes: int
    """Bytes read from a block device; a page cache hit reads none."""
    io_write_bytes: int
    cpu_stall_us: int | None = None
    """PSI ``some`` totals: the time in which a task of the build waited. ``None`` without a cgroup or without PSI."""
    memory_stall_us: int | None = None
    io_stall_us: int | None = None
    samples: tuple[UsageSample, ...] = ()
    host_source: UsageSource | None = None
    """How the host measured a VM build's VMM; ``None`` outside a VM. Its CPU time holds the guest's vCPUs, and its
    memory the guest's RAM, so it never adds to the guest's figures above."""
    host_cpu_user_us: int | None = None
    host_cpu_system_us: int | None = None
    host_peak_memory_bytes: int | None = None
    cores: int = 0
    """``NIX_BUILD_CORES`` of the build; 0 when unknown."""
    oom_kills: int = 0
    """Processes the OOM killer ended in the build's cgroup; 0 without one."""
    own_limit_hits: int = 0
    """How often the build met the memory limit of its own cgroup (``oom`` of ``memory.events.local``). ``oom_kill`` counts a
    kill for the limit of a parent too, so it does not say whose limit it was."""


def with_host(usage: BuildUsage, host: BuildUsage) -> BuildUsage:
    """*usage*, the guest's record, with *host*, the VMM's, as its host cost."""
    return replace(
        usage,
        host_source=host.source,
        host_cpu_user_us=host.cpu_user_us,
        host_cpu_system_us=host.cpu_system_us,
        host_peak_memory_bytes=host.peak_memory_bytes,
    )


def from_rusage(usage: resource.struct_rusage) -> BuildUsage:
    return BuildUsage(
        source=UsageSource.RUSAGE,
        cpu_user_us=round(usage.ru_utime * 1_000_000),
        cpu_system_us=round(usage.ru_stime * 1_000_000),
        # Linux counts `ru_maxrss` in KiB (`getrusage(2)`), darwin in bytes.
        peak_memory_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        io_read_bytes=usage.ru_inblock * BLOCK_BYTES,
        io_write_bytes=usage.ru_oublock * BLOCK_BYTES,
    )


def write_usage(path: Path, usage: BuildUsage) -> None:
    path.write_text(json.dumps(asdict(usage)))


def read_usage(path: Path) -> BuildUsage | None:
    """The usage the helper wrote at *path*, or ``None`` when it wrote none: it failed to set up, or was killed."""
    try:
        data = json.loads(path.read_text())
    except FileNotFoundError:
        return None
    samples = tuple(UsageSample(**sample) for sample in data.get("samples", ()))
    host = data.get("host_source")
    return BuildUsage(
        **{
            **data,
            "source": UsageSource(data["source"]),
            "samples": samples,
            "host_source": None if host is None else UsageSource(host),
        }
    )
