"""What each xdist worker of this suite has for itself: a directory, a build group and its uids.

A build user's lock is a file in the store's state directory (``pynixd_store/builder/users.py``), and each test has a
store of its own. So no lock keeps two workers off one uid, and when a build ends, its daemon kills every process of
that uid (``killUser``): the other worker's build too.
"""

from __future__ import annotations

import os
from pathlib import Path

_WORKER = os.environ.get("PYTEST_XDIST_WORKER", "")
_NUMBER = int(_WORKER.removeprefix("gw") or 0)

ROOT = Path("/var/lib/pynixd-root-tests") / _WORKER
"""Not under ``/tmp``: with build users, Nix refuses a build directory with a world-writable parent
(``checkNotWorldWritable``, ``derivation-builder.cc:356``)."""

GROUP = f"nixbld-{_WORKER}" if _WORKER else "nixbld"
"""The build group. ``tests/derivations/guest`` gives each worker one, with users that no other worker's has."""

IDS_PER_BUILD = 1 << 16

START_ID = 40000 + _NUMBER
"""``start-id`` of a build that takes one uid. Inside a container guest's 65536 ids: the default (``0x34000000``,
``local-settings.hh:145``) maps to no uid there, so a ``chown`` to it fails with ``EINVAL``."""

RANGE_START_ID = 1 + _NUMBER * IDS_PER_BUILD
"""``start-id`` of a build that takes a whole slot: the lowest Nix allows (``user-lock.cc:177``), so the first worker's
slot fits a guest of 65537 ids too."""
