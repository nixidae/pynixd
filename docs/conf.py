from __future__ import annotations

import sys
from pathlib import Path
from typing import TYPE_CHECKING

_DOCS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(_DOCS_DIR.parent))
sys.path.insert(0, str(_DOCS_DIR.parent / "nix" / "shared"))
sys.path.insert(0, str(_DOCS_DIR))

from sphinx_shared import (  # noqa: E402 -- sys.path must be extended first
    author as author,
    autodoc_default_options as autodoc_default_options,
    autodoc_member_order as autodoc_member_order,
    autodoc_typehints as autodoc_typehints,
    exclude_patterns as exclude_patterns,
    extensions as extensions,
    html_theme as html_theme,
    intersphinx_mapping as intersphinx_mapping,
    myst_enable_extensions as myst_enable_extensions,
    myst_heading_anchors as myst_heading_anchors,
    napoleon_google_docstring as napoleon_google_docstring,
    napoleon_numpy_docstring as napoleon_numpy_docstring,
    napoleon_use_rtype as napoleon_use_rtype,
    smartquotes as smartquotes,
    templates_path as templates_path,
)

if TYPE_CHECKING:
    from sphinx.application import Sphinx

project = "pynixd"

WORKING_NOTE = """
```{note}
A working note: a rough record from the work on pynixd, not reviewed like the
rest of these docs. [Working notes](index.md) says more.
```
"""


def _working_note_banner(_app: Sphinx, docname: str, source: list[str]) -> None:
    """Put the banner under the title of every note in `notes/`."""
    if docname.startswith("notes/") and docname != "notes/index":
        title, _, rest = source[0].partition("\n")
        source[0] = f"{title}\n{WORKING_NOTE}\n{rest}"


def setup(app: Sphinx) -> None:
    app.setup_extension("settings_reference")
    app.connect("source-read", _working_note_banner)
