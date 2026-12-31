"""What a build used, as a pynixd builder measured it (nixidae/nixidae#1187).

:attr:`BuildResult.resources` carries it, after every field of Nix's, and only when both peers name
:data:`FEATURE_PYNIXD_BUILD_RESOURCES`. Nix names no such feature, so a Nix peer never sees these bytes.
"""

from __future__ import annotations

from .constants import FEATURE_PYNIXD_HASH_BACKEND, FEATURE_PYNIXD_OUTPUT_CPU, FEATURE_PYNIXD_OUTPUT_TIMES
from .opt_microseconds import OptMicroseconds
from .wire_message import WireField, WireModel


class ResourceSample(WireModel):
    """The build's cgroup at one moment, *at_ms* after the builder started. The counters are cumulative."""

    at_ms: int = 0
    cpu_us: int = 0
    memory_bytes: int = 0
    """``memory.current``: what the build holds now, page cache included."""
    io_read_bytes: int = 0
    io_write_bytes: int = 0


class StepUsage(WireModel):
    """The builder process's ``getrusage`` over one step of output handling (nixidae/nixidae#2186).

    The whole process, so every thread counts: the native extension's workers, and also any other build that
    handled its outputs at the same time. CPU near the wall time means one busy thread, far above it means
    threads, and far below it means waiting.
    """

    user_ms: int = 0
    system_ms: int = 0
    read_blocks: int = 0
    """``ru_inblock``: 512-byte blocks read from a disk, not from the page cache."""


class OutputTimes(WireModel):
    """Milliseconds each step of a build's output handling took, summed over its outputs (nixidae/nixidae#2147).

    Nothing else measures the time between the builder's end and the build's answer: 400 s of a Domicile pin bump
    that no log line explained.
    """

    canonicalise_ms: int = 0
    refscan_ms: int = 0
    rewrite_ms: int = 0
    """Hash rewrites, the copy of a fixed output, and a content-addressed output's hash."""
    nar_hash_ms: int = 0
    place_ms: int = 0
    """The move into the store, and the canonicalisation after it."""
    optimise_ms: int = 0
    sync_ms: int = 0
    sign_ms: int = 0
    check_ms: int = 0
    register_ms: int = 0
    cleanup_ms: int = 0
    """The build directory's removal, and the release of its locks and user."""
    total_ms: int = 0
    """From the builder's end to the build's answer: the steps above, and the waits between them."""
    optimise_backend: str = WireField(default="", needs_features=[FEATURE_PYNIXD_HASH_BACKEND])
    """``native`` or ``python``: how auto-optimise-store hashed the files; empty when it did not run."""
    threads: int = WireField(default=0, needs_features=[FEATURE_PYNIXD_OUTPUT_CPU])
    """What :func:`pynixd_store.native.threads` gave the parallel steps."""
    optimise_walk_ms: int = WireField(default=0, needs_features=[FEATURE_PYNIXD_OUTPUT_CPU])
    """The part of :attr:`optimise_ms` that links the files. A builder that writes the links to its database on their own
    counts that in the rest."""
    canonicalise_cpu: StepUsage = WireField(default_factory=StepUsage, needs_features=[FEATURE_PYNIXD_OUTPUT_CPU])
    refscan_cpu: StepUsage = WireField(default_factory=StepUsage, needs_features=[FEATURE_PYNIXD_OUTPUT_CPU])
    nar_hash_cpu: StepUsage = WireField(default_factory=StepUsage, needs_features=[FEATURE_PYNIXD_OUTPUT_CPU])
    optimise_cpu: StepUsage = WireField(default_factory=StepUsage, needs_features=[FEATURE_PYNIXD_OUTPUT_CPU])
    """Over :attr:`optimise_walk_ms`."""
    sync_cpu: StepUsage = WireField(default_factory=StepUsage, needs_features=[FEATURE_PYNIXD_OUTPUT_CPU])


class BuildResources(WireModel):
    """[measured uint64], then the rest when measured is 1.

    *source* says how far the numbers reach. ``rusage`` is ``wait4`` on the sandbox's first process: CPU and
    block IO of what it reaped, and the memory of its largest single process. ``cgroup`` is the build's own
    cgroup: the whole tree, and the stall times, which ``rusage`` leaves absent.
    """

    measured: int = 0
    source: str = WireField(default="", wire_depends_on=lambda self: self.measured == 1)
    cpu_user_us: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    cpu_system_us: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    peak_memory_bytes: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    io_read_bytes: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    io_write_bytes: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    cpu_stall: OptMicroseconds = WireField(
        default_factory=OptMicroseconds, wire_depends_on=lambda self: self.measured == 1
    )
    """PSI ``some`` total of the build's cgroup: time some task waited for a CPU."""
    memory_stall: OptMicroseconds = WireField(
        default_factory=OptMicroseconds, wire_depends_on=lambda self: self.measured == 1
    )
    io_stall: OptMicroseconds = WireField(
        default_factory=OptMicroseconds, wire_depends_on=lambda self: self.measured == 1
    )
    samples: list[ResourceSample] = WireField(default_factory=list, wire_depends_on=lambda self: self.measured == 1)
    """The time series of a ``cgroup`` record, oldest first. A ``rusage`` record has none."""
    host_source: str = WireField(default="", wire_depends_on=lambda self: self.measured == 1)
    """How the host measured a VM build's VMM, ``rusage`` or ``cgroup``; empty outside a VM, and then the three
    counters below are absent. The VMM's CPU time holds the guest's vCPUs, and its memory the guest's RAM."""
    host_cpu_user_us: int = WireField(
        default=0, wire_depends_on=lambda self: self.measured == 1 and self.host_source != ""
    )
    host_cpu_system_us: int = WireField(
        default=0, wire_depends_on=lambda self: self.measured == 1 and self.host_source != ""
    )
    host_peak_memory_bytes: int = WireField(
        default=0, wire_depends_on=lambda self: self.measured == 1 and self.host_source != ""
    )
    cores: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    """``NIX_BUILD_CORES`` of the build: the parallelism its peak memory belongs to. 0 when unknown."""
    oom_kills: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    """Processes of the build that the kernel's OOM killer ended: ``oom_kill`` of the cgroup's ``memory.events``.
    0 without a cgroup. A build with one failed for want of memory, and may pass with fewer cores."""
    killed_cores: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    """The fewest cores of an earlier attempt of this build that the OOM killer ended; 0 when none did. The builder
    built again with fewer, and the fields above are the last attempt's. nixidae/nixidae#1558."""
    killed_peak_bytes: int = WireField(default=0, wire_depends_on=lambda self: self.measured == 1)
    """That attempt's peak memory: a lower bound on what its cores need."""
    output_times: OutputTimes = WireField(default_factory=OutputTimes, needs_features=[FEATURE_PYNIXD_OUTPUT_TIMES])
    """Measured or not: a build with no usage record still handled its outputs. All zero for a build that failed
    before."""
