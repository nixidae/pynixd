"""pynixd - Python Nix daemon protocol proxy.

Every ``pynixd`` command imports this module first, so it loads nothing of the
daemon: :class:`Server` arrives on the first read (nixidae/nixidae#2322).
"""

import importlib as _importlib
import json as _json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .instance import Server as Server
else:
    # Out of the checker's sight: it would give `pynixd.__file__` this function's type.
    def __getattr__(name: str) -> object:
        if name != "Server":
            raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
        server: object = _importlib.import_module(".instance", __name__).Server
        globals()[name] = server
        return server


__all__ = ["Server"]


# ── Global JSON encoder patch: handle objects with __json__() ──────────
# Allows any class (e.g. StorePath) to define __json__() and be
# transparently serializable via json.dumps() without passing default=str
# at every call site.

_original_json_default = _json.JSONEncoder.default  # type: ignore[assignment]


def _patched_json_default(  # type: ignore[override]
    self: _json.JSONEncoder,
    o: object,
) -> object:
    """Fallback serializer that delegates to ``__json__()`` if available."""
    if hasattr(o, "__json__"):
        return o.__json__()  # type: ignore[no-any-return, attr-defined]
    return _original_json_default(self, o)


_json.JSONEncoder.default = _patched_json_default  # type: ignore[method-assign]
_json._default_encoder = _json.JSONEncoder()  # type: ignore[attr-defined]
