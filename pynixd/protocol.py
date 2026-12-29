"""
Nix daemon protocol types and operation codes.
Protocol versions 1.35+ are supported (negotiated per connection).
"""

from nix_daemon_protocol.wire_ops import WIRE_REGISTRY

from . import serde as serde
from .daemon_extensions import BuildWithTermsRequest, DeltaSinkRequest, DeltaSourceRequest

DELEGATION_FEATURE = "pynixd-delegation"
"""The feature a pynixd names when it connects to a store as a client.

The store, when it is a pynixd, then knows that the builds of the session
are delegated, which its loop guard reads: :exc:`DelegationLoopError`. Nix keeps
only the features it knows, so a plain daemon ignores the name.
"""


def get_extension_features() -> set[str]:
    """The names of pynixd's extension operations that every pynixd serves to every client."""
    return {
        cls.name
        for cls in WIRE_REGISTRY.values()
        if cls.is_extension and not issubclass(cls, (BuildWithTermsRequest, DeltaSinkRequest, DeltaSourceRequest))
    }


def delta_sink_features() -> set[str]:
    """The names of the operations a store that takes deltas serves; pynixd names them only for such a store."""
    return {cls.name for cls in WIRE_REGISTRY.values() if issubclass(cls, DeltaSinkRequest)}


def delta_source_features() -> set[str]:
    """The names of the operations a store that gives deltas serves; pynixd names them only for such a store."""
    return {cls.name for cls in WIRE_REGISTRY.values() if issubclass(cls, DeltaSourceRequest)}
