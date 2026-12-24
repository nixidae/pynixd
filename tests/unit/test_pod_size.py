"""A build pod's cores and requests from its build's history (`pynixd/pod_size.py`)."""

from __future__ import annotations

from pynixd.pod_size import MIN_CPU_MILLIS, MIN_MEMORY_BYTES, SizeSource, size_pod
from pynixd_store.memory_model import MemoryModel

MIB = 2**20
GIB = 2**30


def test_a_build_with_no_history_gets_the_store_s_cores_and_the_template_s_requests() -> None:
    """A sibling pod built with every core of its node, 32 on sg1, and asked for 100m."""
    size = size_pod(cores=8, memory_bytes=16 * GIB, model=None, cores_used=None)

    assert (size.cores, size.cpu_millis, size.memory_bytes) == (8, None, None)
    assert size.cpu_source == size.memory_source == SizeSource.TEMPLATE


def test_the_memory_request_belongs_to_the_cores_the_build_gets() -> None:
    model = MemoryModel(1 * GIB, 2 * GIB)

    size = size_pod(cores=8, memory_bytes=None, model=model, cores_used=None)
    assert (size.cores, size.memory_bytes) == (8, model.peak(8))
    # At most 16 GiB: 7 cores need 15 GiB, 8 need 17.
    bounded = size_pod(cores=8, memory_bytes=16 * GIB, model=model, cores_used=None)
    assert (bounded.cores, bounded.memory_bytes) == (7, model.peak(7))
    assert bounded.memory_source == SizeSource.HISTORY
    # Not even one core fits: one core, and the bound.
    huge = size_pod(cores=8, memory_bytes=2 * GIB, model=MemoryModel(4 * GIB, GIB), cores_used=None)
    assert (huge.cores, huge.memory_bytes) == (1, 2 * GIB)
    assert size_pod(cores=8, memory_bytes=None, model=MemoryModel(0, 1), cores_used=None).memory_bytes == (
        MIN_MEMORY_BYTES
    )


def test_a_limited_pod_holds_its_runner_beside_a_small_build() -> None:
    """GNU hello peaked under 128 MiB in a DaemonSet. A pod of 160 MiB for it and the runner thrashed for 160 s."""
    size = size_pod(cores=8, memory_bytes=None, model=MemoryModel(100 * MIB, 0), cores_used=None, limited=True)

    assert size.memory_bytes == 285 * MIB


def test_a_limited_pod_keeps_room_above_the_peak() -> None:
    model = MemoryModel(4 * GIB, 0)

    size = size_pod(cores=8, memory_bytes=None, model=model, cores_used=None, limited=True)

    assert size.limited
    assert size.memory_bytes == 5 * GIB + 160 * MIB


def test_a_kill_makes_the_next_pod_larger_up_to_the_bound() -> None:
    unmeasured = size_pod(cores=8, memory_bytes=16 * GIB, model=None, cores_used=None, limited=True, at_least=6 * GIB)
    bounded = size_pod(cores=8, memory_bytes=16 * GIB, model=None, cores_used=None, limited=True, at_least=32 * GIB)

    assert (unmeasured.memory_bytes, bounded.memory_bytes) == (6 * GIB, 16 * GIB)


def test_the_cpu_request_is_what_the_build_kept_busy() -> None:
    assert size_pod(cores=8, memory_bytes=None, model=None, cores_used=1.16).cpu_millis == 1200
    assert size_pod(cores=8, memory_bytes=None, model=None, cores_used=0.01).cpu_millis == MIN_CPU_MILLIS
    # Never more than the cores the build gets.
    assert size_pod(cores=4, memory_bytes=None, model=None, cores_used=30.0).cpu_millis == 4000


def test_a_cpu_share_requests_part_of_what_the_build_kept_busy() -> None:
    """A build pod's request is also its CPU weight: a share below 1 overbooks the nodes with builds and puts
    them behind the services on a busy node. The cores the build may use stay the same."""
    full = size_pod(cores=8, memory_bytes=None, model=None, cores_used=1.0)
    quarter = size_pod(cores=8, memory_bytes=None, model=None, cores_used=1.0, cpu_share=0.25)

    # Rounded up to 100m, as every request.
    assert (full.cpu_millis, quarter.cpu_millis) == (1000, 300)
    assert quarter.cores == full.cores == 8
    assert size_pod(cores=8, memory_bytes=None, model=None, cores_used=0.2, cpu_share=0.25).cpu_millis == (
        MIN_CPU_MILLIS
    )


def test_the_client_s_cores_and_a_kill_s_bound_the_cores() -> None:
    assert size_pod(cores=8, memory_bytes=None, model=None, cores_used=None, ceilings=(2, None)).cores == 2
    assert size_pod(cores=8, memory_bytes=None, model=None, cores_used=None, ceilings=(0, 3)).cores == 3


def test_a_pod_no_node_took_asks_for_the_template_s_requests_next() -> None:
    """A history-sized request that no node has room for waits `schedule_seconds`, then the same pod again."""
    model = MemoryModel(GIB, GIB)
    first = size_pod(cores=8, memory_bytes=None, model=model, cores_used=6.0)
    second = size_pod(cores=8, memory_bytes=None, model=model, cores_used=6.0, unplaced=True)

    assert (first.cpu_millis, first.memory_bytes) == (6000, model.peak(8))
    assert (second.cores, second.cpu_millis, second.memory_bytes) == (8, None, None)
