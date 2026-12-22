"""A deferred input: a path the local store does not hold, and what it takes to import it (``docs/design/deferred-inputs.md``)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from nix_daemon_protocol.ids import StoreId
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.signing import KeyOverrides


@dataclass(frozen=True, slots=True)
class DeferredPath:
    """A path a substituter serves, as a probe found it, under the trust of the client that asked.

    The import uses the same substituters and keys, so it takes nothing the probe would have refused.
    """

    info: ValidPathInfo
    """The substituter's narinfo: references and sizes, before the path exists here."""
    substituter_ids: tuple[str, ...]
    keys: KeyOverrides = ()
    held_by: StoreId | None = None
    """The store that built the path and holds it for the request (``docs/design/deferred-outputs.md``); the import
    pulls from it, not from :attr:`substituter_ids`. ``None``: a substituter serves it."""
