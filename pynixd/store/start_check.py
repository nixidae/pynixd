"""What a start says while it checks the store after an unclean stop: more time from systemd, and a line in the log.

A check that said nothing was ended at ``TimeoutStartSec``, and began from zero at the next start
(nixidae/nixidae#2404).
"""

from __future__ import annotations

import math
import time
from typing import Final

import structlog

from ..systemd import notify

log = structlog.get_logger(__name__)

EXTEND_SECONDS: Final = 1800
"""What each message asks for. The largest single path has to fit: 180 GB at 100 MB/s."""
_EXTEND_EVERY: Final = 5.0
_LOG_EVERY: Final = 30.0


class StartCheck:
    """One start's check, from before its first wait."""

    def __init__(self, store_id: str) -> None:
        self._store_id = store_id
        self._began = time.monotonic()
        self._extended = -math.inf
        self._logged = self._began
        self.paths = 0
        """How many paths the check hashes."""

    def waits(self) -> None:
        """Another process checks. Ask for time as in :meth:`goes_on`, but for :data:`EXTEND_SECONDS` in all."""
        if time.monotonic() - self._began < EXTEND_SECONDS:
            self.goes_on()

    def goes_on(self) -> None:
        """Ask systemd for more time, when the last message is old enough."""
        now = time.monotonic()
        if now - self._extended < _EXTEND_EVERY:
            return
        self._extended = now
        try:
            notify(f"EXTEND_TIMEOUT_USEC={EXTEND_SECONDS * 1_000_000}")
        except OSError:
            log.warning("start_not_extended", store_id=self._store_id, exc_info=True)

    def progress(self, done: int, total: int) -> None:
        self.paths = total
        self.goes_on()
        now = time.monotonic()
        if now - self._logged >= _LOG_EVERY:
            self._logged = now
            log.info("unclean_stop_check_progress", store_id=self._store_id, done=done, total=total)
