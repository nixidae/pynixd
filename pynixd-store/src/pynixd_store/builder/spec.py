"""The job pynixd hands the sandbox helper (``child.py``), as JSON.

Its own module so the daemon names the type without importing the helper and its libseccomp.
"""

from __future__ import annotations

import platform
from typing import Final, TypedDict, final

SYSTEMS_32BIT_ARM: Final = ("armv7l-linux", "armv6l-linux", "armv5tel-linux")


def runs_32bit(system: str) -> bool:
    """Whether a build for *system* sees a 32-bit machine (``setPersonality``, ``linux/personality.cc:13``)."""
    return (system == "i686-linux" and platform.machine() == "x86_64") or system in SYSTEMS_32BIT_ARM


class AwsCredentials(TypedDict):
    """:class:`AwsCredentials` (``aws-creds.hh``): what signs an ``s3://`` request."""

    access_key_id: str
    secret_access_key: str
    session_token: str | None


class FetchSpec(TypedDict):
    """``builtin:fetchurl``: the derivation's attributes, the file transfer settings, and what ``runChild`` reads
    on the host (``unix/build/derivation-builder.cc:956``)."""

    fixed_or_impure: bool
    """``isFixed() || isImpure()``: ``builtinFetchurl`` refuses any other derivation (``builtins/fetchurl.cc:28``)."""
    main_url: str | None
    """``None`` for a derivation with no ``url``: ``env.at("url")`` throws then (``builtins/fetchurl.cc:32``)."""
    mirrors: list[str]
    """The hashed-mirror URLs to try first, in order."""
    out: str | None
    unpack: bool
    executable: bool
    tmp_dir: str
    netrc_data: str
    netrc_file: str
    ca_data: str
    ca_file: str
    nix_version: str
    user_agent_suffix: str
    http2: bool
    http3: bool
    connect_timeout: int
    stalled_download_timeout: int
    download_speed: int
    tries: int
    retry_delay_ms: int
    retry_delay_rate_limited_ms: int
    retry_max_delay_ms: int
    retry_jitter: bool
    aws_credentials: dict[str, AwsCredentials]
    """The credentials of each ``s3://`` URL, resolved on the host; a URL with none goes unsigned."""


class BuildenvSpec(TypedDict):
    """``builtin:buildenv``: its output and the derivation's own attributes, ``None`` for one it lacks."""

    out: str | None
    packages: list[tuple[str, bool, int]] | None
    """The ``derivations`` attribute, read: a path, whether it is active, its priority."""
    manifest: str | None


class UnpackChannelSpec(TypedDict):
    """``builtin:unpack-channel``: its output and the derivation's own attributes, ``None`` for one it lacks."""

    out: str | None
    channel_name: str | None
    src: str | None


class DarwinSpec(TypedDict):
    """What ``DarwinDerivationBuilder`` reads to write its sandbox profile and start the builder."""

    sandbox: bool
    """``useSandbox``: the full profile; ``False`` gives the minimal one."""
    paths: list[tuple[str, str, bool]]
    """``getPathsInSandbox``: (path, source, optional), before the inputs."""
    inputs: list[str]
    """The input closure."""
    scratch: list[str]
    """The scratch output paths, which the builder writes."""
    store_dir: str
    network: bool
    """``!isSandboxed()``: a fixed-output or impure build reaches the network."""
    log_violations: bool
    """``darwin-log-sandbox-violations``."""
    additional_profile: str
    """``__sandboxProfile``."""
    build_top: str
    """The builder's directory, the profile's ``_NIX_BUILD_TOP``."""
    allow_local_networking: bool
    """``__darwinAllowLocalNetworking``."""
    platform: str
    """The derivation's system, which picks the slice of a universal builder (``execBuilder``)."""


@final
class RunRequest(TypedDict):
    """Run a build."""

    spec: str
    """The file that holds the helper's :class:`ChildSpec`."""


@final
class RemoveRequest(TypedDict):
    """Delete the trees of a build that ended."""

    remove: list[str]


@final
class KillRequest(TypedDict):
    """End every process of a build user."""

    kill_uid: int


type ForkRequest = RunRequest | RemoveRequest | KillRequest
"""What pynixd asks of the zygote (``zygote.py``), beside the descriptors that come with it."""


REAPI_PORT: Final = 8980
"""On the loopback of the sandbox, which no other process can have taken. ``REAPI_ADDRESS`` names it."""


class ChildSpec(TypedDict):
    builder: str
    args: list[str]
    env: dict[str, str]
    chroot: bool
    """``False`` runs the builder on the host, with no namespace and no chroot (``LinuxDerivationBuilder``)."""
    root: str
    """With *chroot*, the chroot root, prepared by pynixd: ``etc``, ``tmp``, the store directory, ``/dev`` links."""
    binds: list[tuple[str, str, bool]]
    """(path in the sandbox, source on the host, optional)."""
    private_network: bool
    host_sys: bool
    """With *id_range*, bind the host's ``/sys`` instead of a fresh sysfs: a plugin's networked build (``child.py``)."""
    reapi_handoff: str | None
    """With *private_network*, the socket where pynixd takes a listener on :data:`REAPI_PORT` of the sandbox's loopback."""
    pid_namespace: bool
    """With *chroot*, a pid namespace and a fresh ``/proc`` of the helper's own. ``False`` keeps the helper's pid
    namespace and binds its ``/proc``: a container's ``/proc`` is masked, and the kernel then refuses a fresh one in a
    user namespace (measured in a pod, nixidae/nixidae#1560). A sibling sandbox asks for ``False``, and its runner
    sets ``True`` where the container lets it (:func:`sibling.fresh_proc_allowed`)."""
    sandbox_uid: int
    sandbox_gid: int
    work_dir: str
    shm_size: str
    no_new_privileges: bool
    filter_syscalls: bool
    require_drop_groups: bool
    """A chroot build fails when the helper cannot drop its supplementary groups."""
    fetchurl: FetchSpec | None
    """A builtin to run in the sandbox in place of *builder*."""
    buildenv: BuildenvSpec | None
    unpack_channel: UnpackChannelSpec | None
    store_dir: str
    """The logical store directory: a shared mount in the sandbox, where the helper adds a path late."""
    usage_file: str
    """Where the helper writes what the builder used (``usage.py``), on the host."""
    cgroup: str | None
    """The cgroup the helper joins before anything else (``cgroup.py``), or ``None``."""
    cgroup_report: bool
    """The helper reads *cgroup* into *usage_file*: a VM's cgroup is out of the host's reach."""
    sample_seconds: float
    """With *cgroup_report*, how often the helper samples the cgroup; 0 takes no samples."""
    build_user: tuple[int, int] | None
    """The build user's host uid and gid, as root; ``None`` maps the helper's own ids."""
    build_groups: list[int]
    """Without *chroot*, the build user's supplementary groups, which the builder keeps."""
    stack_limit: int
    """The builder's soft stack limit in bytes, or ``RLIM_INFINITY`` (:data:`limits.STACK_AT_START`)."""
    build_ids: int
    """With *build_user*: how many ids from its uid and gid on the build owns (``getUIDCount``)."""
    external: list[str] | None
    """An external builder's argv: the program, its :attr:`args` and the job file (``external-derivation-builder.cc:84``).
    The helper runs it in *work_dir* as the build user, with pynixd's environment, in place of *builder*."""
    system: str
    """The derivation's ``system``, which decides the personality of a Linux build."""
    id_range: bool
    """A build user of 65536 ids (``getUIDCount() != 1``): the builder is root and gets ``/sys`` (``:841``), and its
    *cgroup* is the root of a cgroup namespace of its own (``linux-derivation-builder.cc:899``)."""
    darwin: DarwinSpec | None
    """On darwin, the sandbox profile's inputs: the helper applies it after ``setUser`` and ends its set-up with
    ``\\2`` on the terminal, as Nix's child does. ``None`` on Linux and for an external builder."""
