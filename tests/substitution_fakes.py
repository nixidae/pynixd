"""What a fake `SubstitutionQueue` shares: the answer of `substituters_for`."""

from __future__ import annotations

from typing import Any, cast

from pynixd.substituters import Substituter


class ServesAsBackends:
    """A fake queue whose one backend is itself."""

    async def substituters_for(self, client: Any) -> tuple[Substituter, ...]:  # noqa: ANN401 -- a fake client
        """None with `use-substitutes` off (`worker.cc:32`); else this fake, as pynixd's backend."""
        options = getattr(client, "options", None)
        if options is not None and not options.use_substitutes:
            return ()
        return (Substituter(cast("Any", self), priority=1.0, trusted=False),)
