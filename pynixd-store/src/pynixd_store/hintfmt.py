"""The colours of a Nix message, from :mod:`nix_daemon_protocol.hintfmt`, which a store path's own checks need too."""

from __future__ import annotations

from nix_daemon_protocol.hintfmt import (
    ANSI_BOLD as ANSI_BOLD,
    ANSI_MAGENTA as ANSI_MAGENTA,
    ANSI_NORMAL as ANSI_NORMAL,
    ANSI_RED as ANSI_RED,
    ERROR_PREFIX as ERROR_PREFIX,
    WARNING_PREFIX as WARNING_PREFIX,
    magenta as magenta,
    missing_feature as missing_feature,
    show_error as show_error,
)
