"""NEL: rules in Nix, asked in pynixd's process (docs/design/build-routes.md, docs/design/rules.md).

``rules.plugin.factory = "pynixd_nel:Nel"``. pynixd imports this package at its start, on its main
thread: Nix's garbage collector scans the stack of the thread that imported it for as long as the process lives.
"""

from __future__ import annotations

from .rules import Nel as Nel, Options as Options, RuleError as RuleError
