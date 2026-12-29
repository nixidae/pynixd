"""Every statement pynixd sends to a store database, one set per engine.

Each module holds one group of tables: a frozen dataclass of statements and
one instance per engine. Each instance holds the whole text of each statement:
nothing translates one engine's SQL into another's, and the tests run each set
against its own engine (nixidae/nixidae#1209). Engine control (pragmas,
``BEGIN IMMEDIATE``, checkpoints) is not here: it belongs to the engine's code.
"""

from __future__ import annotations

from dataclasses import dataclass

from . import (
    bucket_id,
    bucket_nar,
    builder_platform,
    codec,
    drv_hash,
    gc,
    held_by,
    links,
    liveness,
    nix,
    observations,
    optimise_queue,
    path_access,
    placement,
    provisioning,
    unsynced,
)
from .bucket_id import BucketIdSql as BucketIdSql
from .bucket_nar import BucketNarSql as BucketNarSql
from .builder_platform import BuilderPlatformSql as BuilderPlatformSql
from .codec import Codec as Codec
from .drv_hash import DrvHashSql as DrvHashSql
from .gc import GcSql as GcSql
from .held_by import HeldBySql as HeldBySql
from .links import LinksSql as LinksSql
from .liveness import LivenessSql as LivenessSql
from .nix import NixSql as NixSql
from .observations import ObservationSql as ObservationSql
from .optimise_queue import OptimiseQueueSql as OptimiseQueueSql
from .path_access import PathAccessSql as PathAccessSql
from .placement import PlacementSql as PlacementSql
from .provisioning import ProvisioningSql as ProvisioningSql
from .unsynced import UnsyncedSql as UnsyncedSql


@dataclass(frozen=True, slots=True)
class Statements:
    """One engine's statements. :attr:`nix` follows the store's ``ValidPaths``, so a database replaces it at open."""

    nix: NixSql
    path_access: PathAccessSql
    observations: ObservationSql
    placement: PlacementSql
    provisioning: ProvisioningSql
    gc: GcSql
    held_by: HeldBySql
    bucket_nar: BucketNarSql
    bucket_id: BucketIdSql
    builder_platform: BuilderPlatformSql
    links: LinksSql
    optimise_queue: OptimiseQueueSql
    unsynced: UnsyncedSql
    drv_hash: DrvHashSql
    liveness: LivenessSql
    codec: Codec


SQLITE = Statements(
    nix=nix.SQLITE,
    path_access=path_access.SQLITE,
    observations=observations.SQLITE,
    placement=placement.SQLITE,
    provisioning=provisioning.SQLITE,
    gc=gc.SQLITE,
    held_by=held_by.SQLITE,
    bucket_nar=bucket_nar.SQLITE,
    bucket_id=bucket_id.SQLITE,
    builder_platform=builder_platform.SQLITE,
    links=links.SQLITE,
    optimise_queue=optimise_queue.SQLITE,
    unsynced=unsynced.SQLITE,
    drv_hash=drv_hash.SQLITE,
    liveness=liveness.SQLITE,
    codec=codec.SQLITE,
)

POSTGRES = Statements(
    nix=nix.POSTGRES,
    path_access=path_access.POSTGRES,
    observations=observations.POSTGRES,
    placement=placement.POSTGRES,
    provisioning=provisioning.POSTGRES,
    gc=gc.POSTGRES,
    held_by=held_by.POSTGRES,
    bucket_nar=bucket_nar.POSTGRES,
    bucket_id=bucket_id.POSTGRES,
    builder_platform=builder_platform.POSTGRES,
    links=links.POSTGRES,
    optimise_queue=optimise_queue.POSTGRES,
    unsynced=unsynced.POSTGRES,
    drv_hash=drv_hash.POSTGRES,
    liveness=liveness.POSTGRES,
    codec=codec.POSTGRES,
)
