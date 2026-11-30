"""The cases of `src/libstore-tests/serve-protocol.cc`, which pynixd has no codec for (nixidae/nixidae#1693).

pynixd speaks no serve protocol: an `ssh://` builder is refused, a NIX-DEVIATION at
`pynixd/session_builders.py`. A codec added for it starts its port here.
"""

from __future__ import annotations

from tests._conftest.nix_golden import cases

SOURCE = "libstore-tests/serve-protocol.cc"


def test_the_file_is_still_there_to_port() -> None:
    """A Nix that moves or empties the file fails here, so the mapping of nixidae/nixidae#1693 sees it."""
    assert len(cases(SOURCE)) == 25
