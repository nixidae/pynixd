"""What pynixd decides, line by line in its log, for a person who knows its parts (``developer.trace``).

Each :class:`Subsystem` has a logger of its own, off until :func:`trace` names it, and then on whatever ``log_level``
is. An embedder may filter by level in structlog's wrapper and not in :mod:`logging`, so the logger brings its own.
"""

from __future__ import annotations

import logging
import math
from enum import StrEnum
from typing import TYPE_CHECKING, Final

import structlog

if TYPE_CHECKING:
    from collections.abc import Collection

    from structlog.stdlib import BoundLogger


class Subsystem(StrEnum):
    BUILDS = "builds"
    """What happens to each build: its waits, the store it runs on, each phase, and how it ends."""
    SCHEDULING = "scheduling"
    """Each placement decision: the stores, their scores, and why a store was left out."""
    YIELDING = "yielding"
    """The limits on builds that keep a machine's other work fast: each move, and what caused it."""


OFF: Final = logging.CRITICAL + 1
STEP: Final = 2.0
"""A limit moves up to ten times a second. A line comes when it is this many times the one of the last line, or less."""


def _name(subsystem: Subsystem) -> str:
    return f"pynixd.trace.{subsystem}"


for _each in Subsystem:
    logging.getLogger(_name(_each)).setLevel(OFF)


def trace(subsystems: Collection[Subsystem]) -> None:
    """Write the decisions of *subsystems* to the log from now on, and of no other."""
    for subsystem in Subsystem:
        logging.getLogger(_name(subsystem)).setLevel(logging.INFO if subsystem in subsystems else OFF)


def traced(subsystem: Subsystem) -> bool:
    return logging.getLogger(_name(subsystem)).isEnabledFor(logging.INFO)


def tell(subsystem: Subsystem, event: str, **values: object) -> None:
    """Write one decision, when *subsystem* is traced. *values* is what the log renders: any type with a ``repr``."""
    if traced(subsystem):
        name = _name(subsystem)
        logger: BoundLogger = structlog.wrap_logger(
            None, wrapper_class=structlog.stdlib.BoundLogger, logger_factory_args=(name,), trace=str(subsystem)
        )
        logger.info(event, **values)


class Moves:
    """Which moves of one limit are worth a line."""

    def __init__(self) -> None:
        self._told = math.inf

    def due(self, limit: float, *, always: bool = False) -> bool:
        """Whether to tell of *limit*; *always* for a move that matters whatever its size."""
        last = self._told
        if not always and (limit == last or last / STEP < limit < last * STEP):
            return False
        self._told = limit
        return True
