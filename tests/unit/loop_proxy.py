"""Enough of `DaemonProxy` for `op_loop` to run, shared by its tests.

`op_loop` is called unbound (`DaemonProxy.op_loop(proxy)`), so this needs
every attribute the loop touches: `r`, `w`, `client`, `session`, `dispatch`,
`send_error`, `version`, `standard_features`, `write_context`, `_op_timing`, `_op_metrics`,
`_metrics_enabled`, `ctx.tracing`, `identity`, `_client_traceparent`, `_parked_at`, `role`, `_request_budget`, and
the reader's `read_ahead` and `bytes_read`. When the
loop grows a new attribute, this is the one place to add it, and every
loop test fails together instead of one fake drifting silently.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

from pynixd.proxy import DaemonProxy
from pynixd.serde.auth import Role
from pynixd.session import Session
from pynixd.tracing import NO_TRACING, SessionIdentity

if TYPE_CHECKING:
    from collections.abc import Sequence


class LoopReader:
    """A reader that answers a list of operation codes, then end of file."""

    def __init__(self, ops: Sequence[int]) -> None:
        self.remaining = list(ops)
        self.reads = 0
        self.bytes_read = 0

    def read_ahead(self) -> bool:
        return False

    async def read_uint64(self) -> int:
        self.reads += 1
        if not self.remaining:
            raise EOFError
        return self.remaining.pop(0)


class LoopProxy:
    """A loop test drives this, and reads what the loop did back."""

    def __init__(
        self, ops: Sequence[int], *, fail: bool = False, metrics_enabled: bool = True, response: Any = None
    ) -> None:
        self.r = LoopReader(ops)
        self.w = SimpleNamespace(drain=self._nothing)
        self.version = None
        self.standard_features: frozenset[str] = frozenset()
        self.write_context = SimpleNamespace(writer=self.w, version=self.version, features=self.standard_features)
        self._response = response
        self.client = SimpleNamespace(flush=self._nothing, traceparent="")
        self.session = Session()
        self.ctx = SimpleNamespace(tracing=NO_TRACING)
        self.identity = SessionIdentity(session="loop", user="tester", role="user", transport="unix", pid=None)
        self._client_traceparent = ""
        self._parked_at: int | None = None
        self.role = Role.USER
        self.errors: list[str] = []
        self.dispatched: list[int] = []
        self._op_timing: dict[int, tuple[int, float]] = {}
        self._op_metrics: dict[tuple[str, str], object] = {}
        self._metrics_enabled = metrics_enabled
        self._fail = fail

    def _request_budget(self, _role: object) -> None:
        return None

    async def _nothing(self) -> None:
        return None

    async def send_error(self, text: str, traces: Sequence[str] = ()) -> None:
        self.errors.append(text)

    async def dispatch(self, op_num: int) -> Any:
        if self._fail:
            raise RuntimeError("the store refused")
        self.dispatched.append(op_num)
        return self._response

    async def run(self) -> None:
        await DaemonProxy.op_loop(cast("DaemonProxy", self))
