"""The abilities of a store that speaks the worker protocol, answered over `execute` and its daemon client.

Stateless: each class reads only what `Store` has (`execute`, `daemon_client`), so a wire store inherits the ones
it has with no order to get wrong. `DaemonStore` and `LocalDBStore` are the wire stores.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.keyed_drv_output import KeyedDrvOutput
from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsRequest
from nix_daemon_protocol.query_missing import QueryMissingRequest
from nix_daemon_protocol.register_drv_output import RegisterDrvOutputRequest
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from pynixd_store.store_path import StorePath

from ..session import serving
from .abilities import BuildingStore, IndexedStore, Unsupported, WritableStore
from .base import _answered
from .daemon_writes import DaemonWrites

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable

    from nix_daemon_protocol.derived_path import DerivedPath
    from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsResponse
    from nix_daemon_protocol.query_missing import QueryMissingResponse
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.source import Source

    from ..connection import ClientConn
    from ..serde import Realisation


class WireWrites(WritableStore):
    """`WritableStore` over the daemon: op 39 and op 44 through `DaemonWrites`, op 42 through `execute`."""

    async def add_to_store(
        self, info: ValidPathInfo, source: Source, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        """The daemon takes op 39."""
        client = self.daemon_client
        if client is None:
            raise Unsupported(f"store {self.store_id} has no daemon to write to")
        await DaemonWrites(client).add_to_store(info, source, repair=repair, dont_check_sigs=dont_check_sigs)

    async def add_multiple_to_store(
        self,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        repair: bool = False,
        dont_check_sigs: bool = False,
    ) -> None:
        """The daemon takes them as one op 44."""
        client = self.daemon_client
        if client is None:
            raise Unsupported(f"store {self.store_id} has no daemon to write to")
        await DaemonWrites(client).add_multiple_to_store(count, paths, repair=repair, dont_check_sigs=dont_check_sigs)

    async def register_drv_output(self, realisation: Realisation, drv_path: StorePath) -> None:
        """The request carries both wire shapes, and the codec writes the one the peers agreed on
        (`realisation-with-path-not-hash`)."""
        if realisation.out_path is None:
            raise ValueError(f"realisation {realisation.id} has no output path")
        request = RegisterDrvOutputRequest(
            realisation=realisation,
            keyed_drv_output=KeyedDrvOutput(drv_path=drv_path, output_name=realisation.id.output_name),
            # The whole path: `Realisation` carries the bare `<hash>-<name>`,
            # and the feature shape writes a `StorePath`. The bare name made the
            # daemon answer "not an absolute path", and `ca:build-cache` read it.
            unkeyed_realisation=UnkeyedRealisation(
                out_path=StorePath(str(realisation.out_path)), signatures=set(realisation.signatures)
            ),
        )
        _answered(await self.execute(request))


class WireIndex(IndexedStore):
    """`IndexedStore` over `execute`."""

    async def query_all_valid_paths(self) -> set[StorePath]:
        response: QueryAllValidPathsResponse = await self.execute(QueryAllValidPathsRequest())
        return _answered(response).paths


class WireBuilds(BuildingStore):
    """`BuildingStore` over `execute`: the daemon substitutes and plans for the client."""

    async def ensure_path(self, path: StorePath, *, logs: ClientConn | None = None) -> None:
        """The substitution streams its log lines to *logs*."""
        with serving(logs):
            _answered(await self.execute(EnsurePathRequest(path=path)))

    async def query_missing(
        self, targets: Iterable[DerivedPath], *, logs: ClientConn | None = None
    ) -> QueryMissingResponse:
        with serving(logs):
            response: QueryMissingResponse = await self.execute(QueryMissingRequest(derived_paths=set(targets)))
        return _answered(response)
