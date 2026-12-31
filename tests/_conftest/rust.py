"""``PYNIXD_NATIVE=0``: a run that proves that pynixd works without its own Rust leaves out the tests of the Rust itself."""

from __future__ import annotations

import os
from typing import Final

import pytest

NEEDS_RUST: Final = pytest.mark.skipif(os.environ.get("PYNIXD_NATIVE") == "0", reason="PYNIXD_NATIVE=0 leaves it out")
BACKENDS: Final = (pytest.param("native", marks=NEEDS_RUST), "python")
