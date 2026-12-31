"""What a build costs, keyed by a derivation identity that outlives a version bump.

The store path of a derivation changes with every input, so it says nothing
about the next build of the same package. The identity here keeps three
things that stay put across a version bump and change when the build is
another kind of build: the name without its version, the system, and a hash
of the shape of the derivation, which is its sorted attribute names and its
``requiredSystemFeatures``. Values stay out of the shape, because a version or
a source hash is a value. nixidae/nixidae#1001.
"""

from __future__ import annotations

import hashlib
import json
import statistics
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Final

from nix_daemon_protocol.basic_derivation import structured_attrs

if TYPE_CHECKING:
    from collections.abc import Iterable

    from nix_daemon_protocol.basic_derivation import BasicDerivation
    from nix_daemon_protocol.build_resources import ResourceSample

SHAPE_HEX_DIGITS = 16
"""64 bits of the SHA-256: no two shapes of one store meet by chance."""


@dataclass(frozen=True)
class DerivationIdentity:
    """The key a build's observations are stored and looked up under."""

    name: str
    system: str
    shape: str
    keys: tuple[str, ...]
    features: tuple[str, ...]


@dataclass
class BuildObservation:
    """What one build cost, by phase. ``None`` is a phase that was not measured."""

    store_id: str
    status: int
    queued_ms: int | None = None
    inputs_ms: int | None = None
    inputs_bytes: int | None = None
    build_ms: int | None = None
    cpu_user_us: int | None = None
    cpu_system_us: int | None = None
    pull_ms: int | None = None
    pull_bytes: int | None = None
    send_ms: int | None = None
    """The part of :attr:`inputs_ms` in which bytes crossed the link; ``None`` when none did, or a delta did."""
    receive_ms: int | None = None
    """The same part of :attr:`pull_ms`."""
    fetch_ms: int | None = None
    """The part of :attr:`inputs_ms` in which the builder downloaded what its own caches hold."""
    import_ms: int | None = None
    """The part in which the local store got what it had to send."""
    wait_ms: int | None = None
    """The part in which another copy sent the same paths. 0 and not ``None`` in each row that has these parts."""
    resource_source: str | None = None
    """How the builder measured the fields below: ``rusage`` or ``cgroup`` (:attr:`BuildResources.source`)."""
    peak_memory_bytes: int | None = None
    io_read_bytes: int | None = None
    io_write_bytes: int | None = None
    cpu_stall_us: int | None = None
    memory_stall_us: int | None = None
    io_stall_us: int | None = None
    samples: tuple[ResourceSample, ...] = ()
    """The builder's time series (:attr:`BuildResources.samples`), oldest first."""
    host_resource_source: str | None = None
    """How the host measured a VM build's VMM (:attr:`BuildResources.host_source`); ``None`` outside a VM."""
    host_cpu_user_us: int | None = None
    host_cpu_system_us: int | None = None
    host_peak_memory_bytes: int | None = None
    cores: int | None = None
    """The cores the build ran with: what the builder reported, else what pynixd gave it."""
    oom_kills: int | None = None
    """The processes the OOM killer ended. A killed attempt is kept beside the successes: its peak is a lower
    bound on what its cores need."""


def name_without_version(name: str) -> str:
    """The name part of ``DrvName::DrvName`` at ``src/libstore/names.cc:22``.

    The version starts at the first ``-`` whose next character is not a letter,
    so ``hello-2.12`` is ``hello``, ``python3.13-foo-bar-1.0`` is
    ``python3.13-foo-bar``, and ``kubecove.drv`` has no version.
    """
    for index, char in enumerate(name[:-1]):
        following = name[index + 1]
        if char == "-" and not (following.isascii() and following.isalpha()):
            return name[:index]
    return name


def identity_of(derivation: BasicDerivation) -> DerivationIdentity:
    """The identity of *derivation*, from ``__json`` when it uses structured attrs.

    A structured-attrs derivation carries everything in that one variable, so
    its environment names nothing else and every such derivation would share
    one shape.
    """
    attrs = structured_attrs(derivation.env)
    attributes = derivation.env if attrs is None else attrs
    keys = tuple(sorted(derivation.env)) if attrs is None else attrs.names
    pname = attributes.get("pname")
    name = str(pname) if pname else name_without_version(str(attributes.get("name") or ""))
    features = tuple(sorted(derivation.required_system_features))
    digest = hashlib.sha256(json.dumps({"features": features, "keys": keys}).encode()).hexdigest()
    return DerivationIdentity(
        name=name,
        system=derivation.platform,
        shape=digest[:SHAPE_HEX_DIGITS],
        keys=keys,
        features=features,
    )


@dataclass(frozen=True)
class StoreLink:
    """How fast a store's recent transfers ran (:func:`measured_speed`), and its dispatch round trip."""

    send_bytes_per_s: float | None = None
    receive_bytes_per_s: float | None = None
    dispatch_ms: int | None = None
    send_start_ms: float | None = None
    receive_start_ms: float | None = None

    def send_seconds(self, size: int) -> float | None:
        return _seconds_for(size, self.send_start_ms, self.send_bytes_per_s)

    def receive_seconds(self, size: int) -> float | None:
        return _seconds_for(size, self.receive_start_ms, self.receive_bytes_per_s)


SMALL_TRANSFER_BYTES: Final = 1_000_000
"""Below this, a transfer's time is its start: the bytes themselves take a few ms."""
SPEED_TRANSFERS: Final = 20
"""The largest transfers that give the rate. More of them bring in smaller ones, whose time is less about the bytes."""


def measured_speed(transfers: Iterable[tuple[int, int]]) -> tuple[float | None, float | None]:
    """The milliseconds before the bytes flow, and the bytes a second after that, of ``(bytes, ms)`` pairs.

    One rate over all bytes and all times does not work: 50 small pulls of 2 s each made a store look 100 times
    slower than it was. In a replay of 5 weeks of builds, a pull of over 100 MB from sg1 was missed by 1,213 s in the
    mean that way, and by 19 s this way. nixidae/nixidae#2337. An answer is ``None`` when no transfer of its size was
    measured.
    """
    ordered = sorted(transfers)
    small = [ms for size, ms in ordered if size < SMALL_TRANSFER_BYTES]
    start_ms = statistics.median(small) if small else None
    largest = [pair for pair in ordered if pair[0] >= SMALL_TRANSFER_BYTES][-SPEED_TRANSFERS:]
    # One that beat the start had a shorter one: its whole time counts. At 0 ms its bytes would make the rate absurd.
    flow_ms = sum(ms - start_ms if start_ms is not None and ms > start_ms else ms for _, ms in largest)
    return start_ms, sum(size for size, _ in largest) * 1000 / flow_ms if flow_ms else None


def link_speed(timed: Iterable[tuple[int, int]], whole: Iterable[tuple[int, int]]) -> tuple[float | None, float | None]:
    """:func:`measured_speed` of the transfers whose bytes had a clock of their own, *timed*.

    The time of *whole* also has the builder's downloads in it, and more: a row of an older pynixd. So its bytes over
    its time are less than the speed, and hold only as a floor until there are :data:`SPEED_TRANSFERS` large timed
    transfers. One of 1 MB alone is a bad teacher, and no speed at all ranks as free.
    ``docs/design/link-speed.md``.
    """
    timed = list(timed)
    start_ms, rate = measured_speed(timed)
    if sum(size >= SMALL_TRANSFER_BYTES for size, _ in timed) >= SPEED_TRANSFERS:
        return start_ms, rate
    # With no start taken off: in such a row the start has downloads in it too.
    _, floor = measured_speed(pair for pair in whole if pair[0] >= SMALL_TRANSFER_BYTES)
    return start_ms, max((each for each in (rate, floor) if each is not None), default=None)


def _seconds_for(size: int, start_ms: float | None, bytes_per_s: float | None) -> float | None:
    """``None`` when nothing measured a transfer of this size: the start alone gave 0.6 s for sends that took 10 s.

    The ranking leaves an unknown part out, as for a store with no history: the first such transfer measures it.
    """
    if size == 0:
        return 0.0
    if bytes_per_s:
        return (start_ms or 0.0) / 1000 + size / bytes_per_s
    return start_ms / 1000 if start_ms is not None and size < SMALL_TRANSFER_BYTES else None


@dataclass(frozen=True)
class ExpectedBytes:
    """The bytes a build of an identity sent to a store, and pulled back, before."""

    inputs: int | None = None
    pull: int | None = None


class BuildEstimateSource(StrEnum):
    """Which history answered a build estimate: the closest one that had rows."""

    SHAPE_ON_STORE = "shape-on-store"
    SHAPE = "shape"
    NAME = "name"


@dataclass(frozen=True)
class BuildEstimate:
    """The median build time from one history, and how old that history is."""

    build_ms: int | None = None
    source: BuildEstimateSource | None = None
    measured_at: int | None = None
    """When the middle one of the store's own rows ended, in seconds since the epoch; ``None`` for another
    history. Not the newest row: one new row of 20 does not move the median, so the estimate is still old.
    nixidae/nixidae#2337."""


@dataclass(frozen=True)
class StoreEstimate:
    """What one build is expected to cost on one store, by phase.

    A field is ``None`` where nothing measured it. A rate of ``None`` leaves the
    phase it prices unknown, and the total sums the known phases only.
    """

    inputs_bytes: int | None = None
    """The NAR bytes of the input closure the store lacks now."""
    pull_bytes: int | None = None
    """The bytes the identity's outputs took to pull before."""
    link: StoreLink = StoreLink()
    build_ms: int | None = None
    build_source: BuildEstimateSource | None = None
    measured_at: int | None = None
    """:attr:`BuildEstimate.measured_at`."""
    setup_seconds: float = 0.0
    """:attr:`remote_setup_seconds` for a remote store, 0 for the local store."""

    @property
    def ship_seconds(self) -> float | None:
        if self.inputs_bytes == 0:
            return 0.0
        return None if self.inputs_bytes is None else self.link.send_seconds(self.inputs_bytes)

    @property
    def pull_seconds(self) -> float | None:
        if self.pull_bytes == 0:
            return 0.0
        return None if self.pull_bytes is None else self.link.receive_seconds(self.pull_bytes)

    @property
    def dispatch_seconds(self) -> float | None:
        return self.link.dispatch_ms / 1000 if self.link.dispatch_ms is not None else None

    @property
    def build_seconds(self) -> float | None:
        return self.build_ms / 1000 if self.build_ms is not None else None

    @property
    def least_seconds(self) -> float:
        """What the store costs when the build itself takes no time; an unknown part counts as nothing.

        Not the dispatch: its median comes from a few answers, and one that waited minutes stays in it for hours.
        """
        return self.setup_seconds + (self.ship_seconds or 0.0) + (self.pull_seconds or 0.0)

    def total_seconds(self, wait_seconds: float | None = None) -> float | None:
        """The known phases summed, a slot wait included: when the outputs are expected local."""
        parts = [
            part
            for part in (
                wait_seconds,
                self.setup_seconds or None,
                self.ship_seconds,
                self.dispatch_seconds,
                self.build_seconds,
                self.pull_seconds,
            )
            if part is not None
        ]
        return sum(parts) if parts else None


def slot_wait_seconds(running: Iterable[tuple[int | None, float | None]], now: float) -> float | None:
    """Seconds until the soonest of the running builds is expected to end.

    Each build is ``(expected ms, monotonic start)``. A build past its
    estimate counts as ending now. ``None`` when no running build is estimated.
    """
    remaining = [
        max(0.0, expected_ms / 1000 - (now - started))
        for expected_ms, started in running
        if expected_ms is not None and started is not None
    ]
    return min(remaining) if remaining else None


def transfer_seconds(expected: ExpectedBytes, link: StoreLink, setup_seconds: float = 0.0) -> float | None:
    """The seconds a delegation is expected to spend outside the build itself.

    ``None`` when no part is known: an unmeasured store keeps today's ranking.
    """
    parts = [
        setup_seconds or None,
        None if expected.inputs is None else link.send_seconds(expected.inputs),
        None if expected.pull is None else link.receive_seconds(expected.pull),
        None if link.dispatch_ms is None else link.dispatch_ms / 1000,
    ]
    known = [part for part in parts if part is not None]
    return sum(known) if known else None
