"""
Nix daemon protocol constants and magic numbers.
"""

from pathlib import Path
from typing import Final

# The feature names are wire constants, and `nix_daemon_protocol` holds them
# with the reference to the Nix source of each one. This module states the
# rest of the wire constants itself, and a second copy of the feature names
# would be a second thing to keep true.
from nix_daemon_protocol.constants import (
    FEATURE_ADD_TEMP_ROOTS as FEATURE_ADD_TEMP_ROOTS,
    FEATURE_ADD_TO_STORE_SCANNING as FEATURE_ADD_TO_STORE_SCANNING,
    FEATURE_DELETE_DEAD_SPECIFIC_REFERRERS as FEATURE_DELETE_DEAD_SPECIFIC_REFERRERS,
    FEATURE_DISABLE_SET_OPTIONS as FEATURE_DISABLE_SET_OPTIONS,
    FEATURE_EXCHANGE_PROTOCOL as FEATURE_EXCHANGE_PROTOCOL,
    FEATURE_OPEN_TELEMETRY as FEATURE_OPEN_TELEMETRY,
    FEATURE_PROVENANCE as FEATURE_PROVENANCE,
    FEATURE_QUERY_ACTIVE_BUILDS as FEATURE_QUERY_ACTIVE_BUILDS,
    FEATURE_QUERY_PATH_INFOS as FEATURE_QUERY_PATH_INFOS,
    FEATURE_REALISATION_WITH_PATH as FEATURE_REALISATION_WITH_PATH,
    FEATURE_SET_OPTIONS_BY_NAME as FEATURE_SET_OPTIONS_BY_NAME,
    FEATURE_SUBMIT_OUTPUT as FEATURE_SUBMIT_OUTPUT,
    FEATURE_VERSIONED_ADD_TO_STORE_MULTIPLE as FEATURE_VERSIONED_ADD_TO_STORE_MULTIPLE,
    MINIMUM_PROTOCOL as MINIMUM_PROTOCOL,
    PYNIXD_FEATURES as PYNIXD_FEATURES,
    STANDARD_FEATURES as STANDARD_FEATURES,
    SUPPORTED_STANDARD_FEATURES as SUPPORTED_STANDARD_FEATURES,
    negotiate_features as negotiate_features,
)


def proto(major: int, minor: int) -> int:
    """Encode a protocol version as a single int."""
    return (major << 8) | minor


def proto_str(version: int) -> str:
    """Format a protocol version int as 'major.minor'."""
    return f"{version >> 8}.{version & 0xFF}"


# ── Protocol Magic ──────────────────────────────────────────────────

WORKER_MAGIC_1: Final[int] = 0x6E697863  # client hello
WORKER_MAGIC_2: Final[int] = 0x6478696F  # server hello
PROTOCOL_VERSION: Final[int] = proto(1, 38)


# ── Diagnostics ───────────────────────────────────────────────────

# The default cap on the stall dump file (`stall_traceback_path`).
#
# Here rather than in `health.py` so `config.py` can name it without importing
# health, which would pull `prometheus_client` into the import path of
# anything that reads configuration. Issue #30 measured what an eager import
# costs every daemon start.
STALL_TRACEBACK_MAX_BYTES: Final[int] = 8 * 1024 * 1024


# ── SSH ───────────────────────────────────────────────────────────

# **Prefer AES-GCM, because almost every box pynixd runs on has AES-NI.**
# asyncssh offers chacha20-poly1305 first, which is the right default for a
# library that cannot know its host and the wrong one here. Measured on a host
# with `aes` and `vaes`, one MiB through asyncssh's own cipher objects:
#
#     chacha20-poly1305@openssh.com   3678 MiB/s   0.27 ms/MiB
#     aes256-gcm@openssh.com          9041 MiB/s   0.11 ms/MiB
#     aes128-gcm@openssh.com         10806 MiB/s   0.09 ms/MiB
#
# That is 2.46x on the cipher, and it is event loop CPU on every byte.
#
# **It does not show end to end, and the reason is worth keeping.** Eight
# concurrent clients moving 128 MiB measured 185-193 MiB/s pushing under
# chacha20 and 165-177 under AES-GCM -- within noise, and if anything worse.
# Crypto is about 0.27 ms/MiB against roughly 7 ms/MiB for the Python that
# forwards the bytes, so it is ~4% of the cost and cannot move the total. The
# saving is real loop CPU (~0.16 ms/MiB, about 460 ms over a 2.8 GiB closure)
# and nothing more. Do not quote the 2.46x as a transfer speedup.
#
# **This only binds where pynixd is the SSH client.** The chosen cipher is the
# first entry of the *client's* list that the server also offers (RFC 4253
# 7.1), and OpenSSH leads with chacha20-poly1305. So a `nix copy` into pynixd
# keeps chacha20 whatever the server offers; changing that needs
# `NIX_SSHOPTS="-c aes256-gcm@openssh.com"` on the pushing side.
#
# **The `^` prefix makes this a preference and not a whitelist.** asyncssh
# reads it as "these first, then the defaults" (`connection._expand_algs`), so
# chacha20 stays available. That matters: a host without AES-NI does software
# AES far slower than chacha20, and pinning AES would punish exactly the hosts
# the default was protecting.
SSH_ENCRYPTION_ALGS: Final[str] = "^aes256-gcm@openssh.com,aes128-gcm@openssh.com"

# A peer that stops answering sends no FIN, so without keepalives a connection
# to it never closes and the builds on it wait forever: 18 builds sat 2 h on a
# wedged VM store. Four missed 15 s probes close it in about a minute, and the
# build then retries elsewhere. nixidae/nixidae#1063.
SSH_KEEPALIVE_INTERVAL: Final[float] = 15.0
SSH_KEEPALIVE_COUNT_MAX: Final[int] = 4

# OpenSSH's defaults (`ssh_config(5)`), which Nix's `ssh` reads. The first value a file sets wins, so the user's
# file comes first. asyncssh reads `GlobalKnownHostsFile` only beside a `UserKnownHostsFile`, so pynixd reads both.
OPENSSH_CONFIG_FILES: Final = ("~/.ssh/config", "/etc/ssh/ssh_config")
OPENSSH_USER_KNOWN_HOSTS: Final = ("~/.ssh/known_hosts", "~/.ssh/known_hosts2")
OPENSSH_GLOBAL_KNOWN_HOSTS: Final = ("/etc/ssh/ssh_known_hosts", "/etc/ssh/ssh_known_hosts2")
SSH_NG_BUILDER_CONNECT_TIMEOUT: Final = 60.0
"""Seconds for a builder to take the connection and log in, which may start on demand or be behind a slow jump host.
Every SSH store has it unless its spec or ``ConnectTimeout`` says otherwise.

NIX-DEVIATION (#27): Nix sets no limit (``SSHMaster::startCommand``, ``ssh.cc:155``), so a host that takes the
connection and says nothing holds a build for as long as it likes. Such a host held the start of a configured builder
on dynhetz, and with it every cache question (nixidae/nixidae#2377). Measure a builder that needs longer and cannot
have ``ConnectTimeout``, to reverse it.
"""
HANDSHAKE_TIMEOUT: Final = 60.0
"""Seconds for a new connection to a store, from the end of the SSH login (or from the start of a socket's connect)
to the end of Nix's handshake: the channel, the remote command and the handshake. The dial and the login keep
their own limit, and the wait for a dial is outside, so a caller that waited in line still has all of it.

NIX-DEVIATION (#27): Nix 2.35.6 sets no limit on these steps (``SSHMaster::startCommand``, ``ssh.cc:151``;
``RemoteStore::initConnection``, ``remote-store.cc:83``). A builder that logged in and then ran no command held each
connection for ever (the community Mac builder, nixidae/nixidae#2379). Measure a store whose handshake needs longer
on a sound link, to reverse it.
"""

NEW_SESSION_LIMIT: Final = SSH_NG_BUILDER_CONNECT_TIMEOUT + HANDSHAKE_TIMEOUT + 10.0
"""Seconds for a silent store to take a new session, when nothing but that says whether it lives
(``docs/design/liveness.md``, parts B and K). The login's and the handshake's own limits end it first; this bounds
the wait for another caller's dial too."""

STORE_START_LIMIT: Final = 120.0
"""How long the start of a store that dials, configured or named by a client, may take: connect, login, the remote command and Nix's
handshake. It holds one login (:data:`SSH_NG_BUILDER_CONNECT_TIMEOUT`) and one handshake (:data:`HANDSHAKE_TIMEOUT`);
a store with a longer login gets more (:func:`~pynixd.store_start.start_limit`). A builder that logged in and never
answered its command held its start for good (nixidae/nixidae#2377); over the limit, the start counts as failed and
:meth:`Server._restart <pynixd.instance.Server._restart>` tries again. Not an
:class:`~pynixd.store.engine_store.EngineStore`: its start migrates its database, which may take minutes, and a cut
migration would be cut again at each restart. The probe builds of a reconnect have the same limit."""

SSH_KNOWN_HOSTS_FILE: Final = Path("/var/lib/pynixd/known_hosts")
"""Where pynixd records the key each SSH peer presents first. nixidae/nixidae#1811."""
SSH_KNOWN_HOSTS_FILE_ENV: Final = "PYNIXD_SSH_KNOWN_HOSTS_FILE"
ACCEPT_ANY_HOST_KEY: Final = "accept-any"
"""The ``known_hosts`` of an SSH store that accepts any host key: a loopback VM whose key changes at each boot."""


# ── Stderr message types ──────────────────────────────────────────

STDERR_NEXT: Final[int] = 0x6F6C6D67
STDERR_LAST: Final[int] = 0x616C7473
STDERR_ERROR: Final[int] = 0x63787470
STDERR_START_ACTIVITY: Final[int] = 0x53545254
STDERR_STOP_ACTIVITY: Final[int] = 0x53544F50
STDERR_RESULT: Final[int] = 0x52534C54
