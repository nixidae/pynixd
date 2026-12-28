"""NEL: a client's rule in Nix, asked in pynixd's process (docs/design/build-routes.md).

``provisioning.route_plugin.factory = "pynixd_nel:open_rules"``. pynixd imports this package at its start, on its main
thread: Nix's garbage collector scans the stack of the thread that imported it for as long as the process lives.
"""

from __future__ import annotations

from .rules import Options as Options, RuleError as RuleError, open_rules as open_rules
