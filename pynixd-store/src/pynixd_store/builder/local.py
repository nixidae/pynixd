"""A local build in pynixd's sandbox: ``DerivationBuildingGoal`` and ``DerivationBuilderImpl`` for one derivation.

``pynixd/docs/design/builder.md`` holds the scope. :func:`unsupported` names what
pynixd does not build; the caller refuses those before anything starts.
"""

from __future__ import annotations

import contextlib
import errno
import functools
import json
import os
import signal
import socket
import sys
import tempfile
import termios
import time
import tty
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Final
from urllib.parse import unquote, urlsplit

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.basic_derivation import bool_attr
from nix_daemon_protocol.build_resources import OutputTimes
from nix_daemon_protocol.build_result import BuildResultStatus
from nix_daemon_protocol.derivation_env import off_loop, text_size
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.protocol import Verbosity
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath

from .. import native, optimise
from ..active_builds import ActiveBuild
from ..add import (
    PathLock,
    acquire_all,
    delete_path,
    one_unit,
    release_locks,
    sync_store_path,
    syncs_each_path,
    syncs_repair,
)
from ..content_address import Method, fixed_output_address, output_method
from ..drv_parser import BUILDER_RPC as BUILDER_RPC, REAPI as REAPI
from ..hintfmt import ANSI_BOLD, ANSI_NORMAL, ANSI_RED, magenta, missing_feature, show_error
from ..limits import STACK_AT_START
from ..live_log import LiveLog
from ..s3_url import S3URLError, object_url, parse as parse_s3_url
from ..signing import fingerprint, read_secret_keys
from . import buildenv, cgroup as build_cgroup, darwin, hooks, users as build_users
from .buildlog import BuildLog
from .capabilities import TERM_FEATURES
from .env import (
    HOME_DIR,
    NETWORK_NSSWITCH,
    SANDBOX_BUILD_DIR,
    SANDBOX_HOSTS,
    build_env,
    check_build_dir,
    export_requests,
    impure_host_paths,
    rewrite_strings,
    sandbox_group,
    sandbox_passwd,
    structured_attrs_reason,
)
from .helpers import HelperProcess, Helpers
from .jsonlog import Message
from .outputs import (
    BuildFailure,
    PlainError,
    check_outputs,
    collect_outputs,
    compare_outputs,
    discarded_references,
    known_paths,
    measured,
    ms_since,
    output_checks,
    output_locks,
    output_rewrites,
    place_outputs,
    scratch_paths,
)
from .plugin import SHARED_TREE, PluginBuild, PluginError, SandboxShape
from .restriction import REAPI_HANDOFF_NAME, REAPI_SOCKET_NAME, SOCKET_NAME, RestrictionContext
from .runner import RunnerSandbox
from .settings import ENFORCED_RULE, ONLY_NO_CHROOT_RULE, SandboxPath, no_chroot_refusal
from .sibling import SiblingSandbox
from .site import KVM_DEVICE, BuilderFailed, BuildPaths, BuildSite, HostSite, builder_ended, choose_site, listen
from .spec import REAPI_PORT, AwsCredentials, BuildenvSpec, ChildSpec, DarwinSpec, FetchSpec
from .usage import USAGE_NAME
from .vm import BuildVm

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Iterable, Mapping, Sequence, Set

    from nix_daemon_protocol.basic_derivation import BasicDerivation
    from nix_daemon_protocol.valid_path_info import ValidPathInfo

    from ..engine import StoreEngine
    from .buildlog import Output
    from .darwin_vm import DarwinBuildVm
    from .outputs import Collected
    from .plugin import DerivationPlugin, Lasting, SandboxAdditions, SavedTree
    from .restriction import ActionServer, RecursiveServer
    from .settings import BuildSettings, ExternalBuilder
    from .usage import BuildUsage, UsageSample

_log = structlog.get_logger(__name__)

SANDBOX_UID, SANDBOX_GID = 1000, 100
"""``sandboxUid`` and ``sandboxGid`` without build users (``linux-derivation-builder.cc:430``)."""

USER_POLL_SECONDS = 0.5
"""How often a build that found every build user busy asks again; Nix's goal waits too (``waitForAWhile``)."""

BUSY_SECONDS = 60.0
"""How long a build waits when no build of its pool holds a user and every user has processes of others."""

GONE_SECONDS = 2.0
"""How long the processes of a stopped build may take to end once the kernel has killed them."""
GONE_POLL_SECONDS = 0.01

TERMINAL_BYTES = 1024 * 1024
"""More than the kernel holds for one terminal: at most 640 KiB (``TTYB_DEFAULT_MEM_LIMIT``, ``tty_buffer.c``)."""

EXIT_GRACE = 1.0
"""Seconds a builder has to exit once its log ends, before pynixd kills it; Nix gives none."""

STOP_GRACE = 5.0
"""How long the helper of a stopped build may take to end the builder's processes."""

DISK_FULL_BYTES = 8 * 1024 * 1024
"""Less free space than this after a failure is a full disk (``decideWhetherDiskFull``, ``derivation-builder.cc:304``)."""

DEV_FILES = ("/dev/full", "/dev/null", "/dev/random", "/dev/tty", "/dev/urandom", "/dev/zero")

DARWIN = sys.platform == "darwin"
"""``DarwinDerivationBuilder``: never a chroot; ``useSandbox`` picks the sandbox profile instead."""


def uses_sandbox(drv: BasicDerivation, settings: BuildSettings, *, relocated: bool) -> bool:
    """``makeDerivationBuilder`` (``unix/build/derivation-builder.cc:1751``): whether the build gets the chroot.

    *relocated* is ``isRelocatedStore``: a store whose real directory is not its logical one always sandboxes.
    ``build`` refuses ``__noChroot`` under ``sandbox = true`` first, as Nix does.
    """
    if relocated:
        return True
    if settings.only_no_chroot:
        # Not the derivation's word: `_only_no_chroot_refusal` refuses each one that has no `__noChroot`.
        return False
    if settings.sandbox == "true":
        return True
    if settings.sandbox == "false":
        return False
    return not bool_attr(drv.env, "__noChroot", default=False) and all(
        o.kind not in (OutputKind.CA_FIXED, OutputKind.IMPURE) for o in drv.outputs.values()
    )


def _reaches_network(drv: BasicDerivation) -> bool:
    return any(o.kind in (OutputKind.CA_FIXED, OutputKind.IMPURE) for o in drv.outputs.values())


def in_linux_guest(
    drv: BasicDerivation,
    settings: BuildSettings,
    vm: BuildVm | DarwinBuildVm | SiblingSandbox | RunnerSandbox | None,
) -> bool:
    """Whether a Mac builds *drv* in its Linux build VM: the helper's job is then Linux's, not darwin's."""
    return isinstance(vm, BuildVm) and vm.builds(drv.platform) and external_builder(drv, settings) is None


def external_builder(drv: BasicDerivation, settings: BuildSettings) -> ExternalBuilder | None:
    """``findExternalDerivationBuilderIfSupported`` (``globals.cc:283``): the first entry for the derivation's system."""
    return next((b for b in settings.external_builders if drv.platform in b.systems), None)


def unsupported(
    drv: BasicDerivation, settings: BuildSettings, *, store_dir: str, relocated: bool, vm: BuildVm | None = None
) -> str | None:
    """Why pynixd does not build this derivation, or ``None`` when it builds it.

    *relocated* is whether the store's real directory is not its logical one (``isRelocatedStore``). *vm* is the
    store's build VM, which on a Mac builds Linux's systems too.
    """
    if not sys.platform.startswith("linux") and not DARWIN:
        return "pynixd builds on Linux and darwin only"
    builtin = drv.builder.startswith("builtin:")
    if builtin and (reason := _builtin_unsupported(drv, settings)) is not None:
        return reason
    # A builtin builds on any platform (`derivation-building-goal.cc:420`), and an external builder on its own.
    foreign = drv.platform != settings.system and drv.platform not in settings.extra_platforms
    in_guest = in_linux_guest(drv, settings, vm)
    if foreign and not builtin and not in_guest and external_builder(drv, settings) is None:
        return f"the platform {drv.platform}"
    if in_guest and vm is not None and vm.passt is None and _reaches_network(drv):
        return f"a fixed-output or impure {drv.platform} build needs the build VM's network, which this host has not"
    if "__json" in drv.env and (reason := structured_attrs_reason(drv.env)) is not None:
        return reason
    try:
        export_requests(drv.env, store_dir)
    except ValueError as e:
        return f"exportReferencesGraph with {e}"
    try:
        output_checks(drv.env)
        discarded_references(drv.env)
    except ValueError as e:
        return f"structured attrs with {e}"
    kinds = {o.kind for o in drv.outputs.values()}
    if OutputKind.DEFERRED in kinds:
        return "a deferred output"
    if len(kinds) != 1 or (OutputKind.CA_FIXED in kinds and len(drv.outputs) != 1):
        return f"the outputs {sorted(drv.outputs)} of kinds {sorted(k.name for k in kinds)}"
    git = any(o.method and output_method(o.method)[0] is Method.GIT for o in drv.outputs.values())
    if git and not settings.git_hashing:
        return "a Git-hashed output without git-hashing"
    return None


def _only_no_chroot_refusal(
    drv_path: StorePath, drv: BasicDerivation, *, use_sandbox: bool, external: bool
) -> str | None:
    """Why ``only_no_chroot`` refuses the build, or ``None``: the machine's own check, whatever the controller sent."""
    if not bool_attr(drv.env, "__noChroot", default=False):
        return f"derivation '{magenta(drv_path)}' has no '__noChroot', and {ONLY_NO_CHROOT_RULE}"
    if external:
        return f"derivation '{magenta(drv_path)}' has an external builder, and {ONLY_NO_CHROOT_RULE}"
    if any(o.kind not in (OutputKind.INPUT_ADDRESSED, OutputKind.CA_FIXED) for o in drv.outputs.values()):
        return f"derivation '{magenta(drv_path)}' does not name its output paths, and {ONLY_NO_CHROOT_RULE}"
    if use_sandbox:
        return f"derivation '{magenta(drv_path)}' would build in the sandbox, and {ONLY_NO_CHROOT_RULE}"
    return None


def _enforcement_refusal(
    drv_path: StorePath, drv: BasicDerivation, settings: BuildSettings, *, use_sandbox: bool, external: bool
) -> str | None:
    """Why ``enforce_sandbox`` or ``only_no_chroot`` refuses the build, or ``None``.

    It reads what the build would do, not the settings that led there: a way around the sandbox that no other check
    knows ends here.
    """
    if settings.only_no_chroot:
        return _only_no_chroot_refusal(drv_path, drv, use_sandbox=use_sandbox, external=external)
    if not settings.enforce_sandbox:
        return None
    if external:
        return f"derivation '{magenta(drv_path)}' has an external builder, and {ENFORCED_RULE}"
    if (refused := no_chroot_refusal(drv_path, drv.env)) is not None:
        return refused
    if not use_sandbox:
        return f"derivation '{magenta(drv_path)}' would build outside the sandbox, and {ENFORCED_RULE}"
    return None


def _builder_refusal(
    drv_path: StorePath,
    drv: BasicDerivation,
    settings: BuildSettings,
    *,
    use_sandbox: bool,
    relocated: bool,
    darwin_host: bool,
) -> str | None:
    """What ``makeDerivationBuilder`` (``derivation-builder.cc:1751``) throws before the build starts, or ``None``.

    *darwin_host*: the build runs under the darwin helper, not in a Mac's Linux build VM.
    """
    no_chroot = bool_attr(drv.env, "__noChroot", default=False)
    if settings.sandbox == "true" and no_chroot and not settings.only_no_chroot:
        return f"derivation '{magenta(drv_path)}' has '__noChroot' set, but that's not allowed when 'sandbox' is 'true'"
    if darwin_host and settings.sandbox == "true" and darwin.additional_profile(drv.env):
        return (
            f"derivation '{magenta(drv_path)}' specifies a sandbox profile, "
            "but this is only allowed when 'sandbox' is 'relaxed'"
        )
    if darwin_host and relocated:
        return "building using a diverted store is not supported on this platform"
    if not use_sandbox and "uid-range" in drv.required_system_features:
        return "feature 'uid-range' is only supported in sandboxed builds"
    return None


def _user_refusal(settings: BuildSettings, *, auto: bool) -> str | None:
    """What ``AutoUserLock::acquire`` (``user-lock.cc:176``) throws before it takes a user, or ``None``."""
    if not auto:
        return None
    if not settings.auto_allocate_feature:
        return missing_feature("auto-allocate-uids")
    # NIX-DEFECT (#23): `user-lock.cc:177` checks `start-id` and `id-count`, settings from `nix.conf`, with
    # `assert`, so a typo aborts the process. pynixd refuses the build with an error that names the setting;
    # Lillecarl/nix#395.
    if settings.start_id <= 0:
        return f"setting '{magenta('start-id')}' must be greater than 0, not {magenta(settings.start_id)}"
    if settings.id_count % build_users.IDS_PER_BUILD:
        return (
            f"setting '{magenta('id-count')}' must be a multiple of {build_users.IDS_PER_BUILD}, "
            f"not {magenta(settings.id_count)}"
        )
    if settings.start_id + settings.id_count > 0xFFFFFFFF:
        return (
            f"settings '{magenta('start-id')}' and '{magenta('id-count')}' end at "
            f"{magenta(settings.start_id + settings.id_count)}, past the last uid {0xFFFFFFFF}"
        )
    return None


def _chroot_refusal(
    drv: BasicDerivation, settings: BuildSettings, user: build_users.BuildUser | None, *, chroot: bool
) -> str | None:
    """What ``prepareUser`` (``linux-derivation-builder.cc:448``) and ``setupBuildChroot`` (``chroot.cc:52``) throw."""
    if chroot and user is not None and user.count != 1 and not settings.cgroups_feature:
        return missing_feature("cgroups")
    if chroot and "uid-range" in drv.required_system_features and (user is None or user.count < 65536):
        return f"feature 'uid-range' requires the setting '{magenta('auto-allocate-uids')}' to be enabled"
    return None


def rejection(drv_path: StorePath, drv: BasicDerivation, settings: BuildSettings) -> str | None:
    """``reject`` (``derivation-building-goal.cc:289``): why this store cannot build *drv*, in Nix's words, or ``None``.

    Each reason that applies adds its lines, in Nix's order. pynixd runs no build hook (``:620``): its scheduler
    places a build on a builder before the sandbox sees it. An external builder for the system takes the build
    before any check (``derivation-building-goal.cc:343``), ``max-jobs = 0`` included.
    """
    if external_builder(drv, settings) is not None:
        return None
    reasons = ""
    if settings.max_jobs == 0:
        reasons += (
            f"\nReason: {ANSI_RED}local builds are disabled{ANSI_NORMAL} (max-jobs = 0)"
            "\nHint: set 'max-jobs' to a non-zero value to enable local builds, "
            "or configure remote builders via 'builders'"
        )
    foreign = drv.platform != settings.system and drv.platform not in settings.extra_platforms
    if foreign and not drv.builder.startswith("builtin:"):
        reasons += (
            f"\nReason: {ANSI_RED}platform mismatch{ANSI_NORMAL}"
            f"\nRequired system: '{magenta(drv.platform)}'\nCurrent system: '{magenta(settings.system)}'"
        )
    required = set(drv.required_system_features)
    # `getRequiredSystemFeatures` (`derivation-options.cc:361`): an output path not known yet needs the feature.
    if any(o.kind in (OutputKind.CA_FLOATING, OutputKind.IMPURE, OutputKind.DEFERRED) for o in drv.outputs.values()):
        required.add("ca-derivations")
    if not required <= settings.system_features:
        reasons += (
            f"\nReason: {ANSI_RED}missing system features{ANSI_NORMAL}"
            f"\nRequired features: {{{', '.join(sorted(required))}}}"
            f"\nAvailable features: {{{', '.join(sorted(settings.system_features - (TERM_FEATURES - required)))}}}"
        )
    if not reasons:
        return None
    return f"Cannot build '{magenta(drv_path)}'.{reasons}"


def _url_unsupported(url: str) -> str | None:
    """Why pynixd refuses *url*: it has no scheme. curl takes every scheme, as in Nix's ``curlFileTransfer``,
    and the helper turns ``s3://`` into HTTP (``filetransfer.cc:1294``)."""
    scheme, sep, _rest = url.partition("://")
    if not sep:
        return f"builtin:fetchurl of the URL scheme '{scheme}'"
    return None


def _is_s3(url: str) -> bool:
    return url.partition("://")[0].lower() == "s3"


def _aws_credentials(
    main: str | None, mirrors: Sequence[str], resolve: Callable[[str | None], AwsCredentials | None] | None
) -> dict[str, AwsCredentials]:
    """The credentials of each ``s3://`` URL: *resolve* takes a profile, ``None`` for the default chain.

    Nix's parent resolves those of the main URL, and they sign every S3 request (``derivation-builder.cc:622``,
    ``builtins/fetchurl.cc:47``). Without them Nix's child asks the chain for each URL (``filetransfer.cc:1309``).
    The helper cannot ask in the chroot, so pynixd asks for it here.
    """
    urls = [url for url in (main, *mirrors) if url is not None and _is_s3(url)]
    if resolve is None or not urls:
        return {}
    by_profile: dict[str | None, AwsCredentials | None] = {}

    def credentials(url: str) -> AwsCredentials | None:
        try:
            profile = parse_s3_url(url).profile
        except S3URLError:
            return None
        if profile not in by_profile:
            by_profile[profile] = resolve(profile)
        return by_profile[profile]

    if main is not None and _is_s3(main) and (first := credentials(main)) is not None:
        return dict.fromkeys(urls, first)
    return {url: found for url in urls if (found := credentials(url)) is not None}


def _builtin_unsupported(drv: BasicDerivation, settings: BuildSettings) -> str | None:
    if drv.builder == "builtin:buildenv":
        return _buildenv_unsupported(drv)
    if drv.builder == "builtin:fetchurl":
        return _fetchurl_unsupported(drv, settings)
    return None


def _builtin_env(drv: BasicDerivation) -> dict[str, str]:
    """The ``env`` a builtin reads: ``StructuredAttrs::tryExtract`` takes ``__json`` out of it (``derivations.cc:1031``).

    A structured-attrs derivation keeps every attribute in ``__json``, so the builtin finds its own missing.
    """
    return {name: value for name, value in drv.env.items() if name != "__json"}


def _buildenv_unsupported(drv: BasicDerivation) -> str | None:
    """A malformed ``derivations`` is a ``stoi`` throw or undefined behaviour."""
    env = _builtin_env(drv)
    if "derivations" in env and buildenv.packages(env["derivations"]) is None:
        return "builtin:buildenv with derivations that Nix cannot read"
    return None


def _buildenv_spec(drv: BasicDerivation, out: str | None) -> BuildenvSpec:
    """``builtinBuildenv`` reads the derivation's own attributes, not the builder's environment (``buildenv.cc:175``)."""
    env = _builtin_env(drv)
    derivations = env.get("derivations")
    return {
        "out": out,
        "packages": None if derivations is None else buildenv.packages(derivations),
        "manifest": env.get("manifest"),
    }


def _fetchurl_unsupported(drv: BasicDerivation, settings: BuildSettings) -> str | None:
    """Why pynixd refuses this builtin. The helper refuses the rest in Nix's words (``builtins/fetchurl.cc:24``)."""
    main = _builtin_env(drv).get("url")
    for url in ((main,) if main is not None else ()) + tuple(_mirror_urls(drv, settings)):
        if (reason := _url_unsupported(url) or _closed(url, settings.closed_buckets)) is not None:
            return reason
    return None


def _closed(url: str, buckets: Set[str]) -> str | None:
    """Why no build reads *url*: pynixd would sign it, and *buckets* are its own.

    The name counts anywhere in the host and the path that the request goes to: an ``endpoint`` in *url* can move it.
    """
    if not buckets or not _is_s3(url):
        return None
    try:
        asked = urlsplit(object_url(parse_s3_url(url)))
    except S3URLError:
        return None  # the helper refuses it in Nix's words
    where = unquote(f"{asked.netloc}{asked.path}").lower()
    return next(
        (f"a download from the bucket '{name}', which pynixd uses itself" for name in buckets if name in where), None
    )


def _mirror_urls(drv: BasicDerivation, settings: BuildSettings) -> list[str]:
    """The hashed mirrors ``builtinFetchurl`` tries for a flat fixed output (``builtins/fetchurl.cc:76``)."""
    out = drv.outputs.get("out")
    if out is None or out.kind is not OutputKind.CA_FIXED or not out.method:
        return []
    method, algo = output_method(out.method)
    if method not in (Method.FLAT, Method.TEXT):
        return []
    digest = fixed_output_address(out.method, out.hash_digest).digest.hex()
    return [f"{m if m.endswith('/') else m + '/'}{algo}/{digest}" for m in settings.transfer.hashed_mirrors]


def _read_or_empty(path: str | None) -> str:
    """``readFile`` with ``SystemError`` ignored, as ``runChild`` reads netrc and the CA file (``:956``)."""
    if path is None:
        return ""
    try:
        return Path(path).read_bytes().decode("utf-8", "surrogateescape")
    except OSError:
        return ""


def _fetch_spec(
    drv: BasicDerivation,
    settings: BuildSettings,
    out: str | None,
    build_dir: str,
    aws_credentials: Callable[[str | None], AwsCredentials | None] | None,
) -> FetchSpec:
    transfer = settings.transfer
    env = _builtin_env(drv)
    main_url = env.get("url")
    mirrors = _mirror_urls(drv, settings)
    return {
        # `type()` is the derivation's, and every output has the one kind (`derivations.cc:325`).
        "fixed_or_impure": any(o.kind in (OutputKind.CA_FIXED, OutputKind.IMPURE) for o in drv.outputs.values()),
        "main_url": main_url,
        "mirrors": mirrors,
        "out": out,
        "unpack": env.get("unpack", "") == "1",
        "executable": env.get("executable") == "1",
        "tmp_dir": build_dir,
        "netrc_data": _read_or_empty(transfer.netrc_file),
        "netrc_file": transfer.netrc_file,
        "ca_data": _read_or_empty(transfer.ssl_cert_file),
        "ca_file": "",
        "nix_version": settings.nix_version,
        "user_agent_suffix": transfer.user_agent_suffix,
        "http2": transfer.http2,
        "http3": transfer.http3,
        "connect_timeout": transfer.connect_timeout,
        "stalled_download_timeout": transfer.stalled_download_timeout,
        "download_speed": transfer.download_speed,
        "tries": transfer.tries,
        "retry_delay_ms": transfer.retry_delay_ms,
        "retry_delay_rate_limited_ms": transfer.retry_delay_rate_limited_ms,
        "retry_max_delay_ms": transfer.retry_max_delay_ms,
        "retry_jitter": transfer.retry_jitter,
        "aws_credentials": _aws_credentials(main_url, mirrors, aws_credentials),
    }


@dataclass
class LocalBuildResult:
    status: BuildResultStatus
    error_msg: str = ""
    start_time: int = 0
    stop_time: int = 0
    outputs: dict[str, ValidPathInfo] = field(default_factory=dict)
    paths: dict[str, StorePath] = field(default_factory=dict)
    """The path of each output, on success: built, or valid before."""
    raised: bool = False
    """A plain ``Error`` (:class:`PlainError`): it escapes Nix's worker and ends the request. *error_msg* is its message,
    which ``Store::buildDerivation`` renders for op 36 (``entry-points.cc:89``)."""
    output_times: OutputTimes | None = None
    """How long each step of output handling took, once it ran."""


def _mkdir(path: Path, mode: int) -> None:
    """``mkdir`` with exactly *mode*: Linux gives a directory made in a setgid one S_ISGID whatever the mode.

    A Kubernetes ``fsGroup`` volume is setgid. Under it every directory of the build inherits the bit, and Nix's
    seccomp filter refuses each chmod that keeps it: stdenv's unpack failed in a build pod (nixidae/nixidae#1642).
    """
    path.mkdir(mode)
    path.chmod(mode)


def _prepare(
    engine: StoreEngine,
    drv_path: StorePath,
    settings: BuildSettings,
    user: build_users.BuildUser | None = None,
    *,
    chroot: bool = True,
    top: Path | None = None,
) -> BuildPaths:
    """``startBuild`` up to the environment, and ``setupBuildChroot`` (``unix/build/chroot.cc:12``) with *chroot*.

    With *user*, the build directory is the build user's, and the chroot's root and store its group's. *top* is
    a fixed top directory in place of a new one: a runner container mounts its ``build`` directory by its path.

    NIX-DEVIATION (#27): without the chroot, ``setBuildTmpDir``
    (``unix/build/derivation-builder-impl.hh:215``) gives the builder the top
    directory itself. pynixd gives it the ``build`` directory in it, as in the
    sandbox, because the top directory holds the helper's job and its usage
    file, which the build user must not replace. Only the path differs; a
    build that prints ``$NIX_BUILD_TOP`` shows it.
    """
    layout = engine.layout
    build_dir = Path(settings.build_dir) if settings.build_dir else layout.state_dir / "builds"
    build_dir.mkdir(parents=True, exist_ok=True)
    if user is not None:
        build_users.check_not_world_writable(build_dir)
    if top is None:
        top = Path(tempfile.mkdtemp(prefix="nix-", dir=build_dir))
        top.chmod(0o700)
    else:
        delete_path(top)
        top.parent.mkdir(parents=True, exist_ok=True)
        _mkdir(top, 0o700)
    tmp = top / "build"
    _mkdir(tmp, 0o700)
    build_users.chown_to(user, tmp)
    if not chroot:
        if user is not None:
            # The build user passes through the top directory, and lists or replaces nothing in it.
            top.chmod(0o711)
        return BuildPaths(top, tmp, None, None)

    real = layout.real_path(drv_path)
    chroot_parent = real.with_name(f"{real.name}.chroot")
    delete_path(chroot_parent)
    _mkdir(chroot_parent, 0o700)
    root = chroot_parent / "root"
    # `setupBuildChroot` (`chroot.cc:30`): the root of a build of many ids is its own.
    id_range = user is not None and user.count != 1
    _mkdir(root, 0o755 if id_range else 0o750)
    if user is not None:
        os.chown(root, user.uid if id_range else 0, user.gid)
    (root / "tmp").mkdir()
    (root / "tmp").chmod(0o1777)
    store = root / str(layout.store_dir).lstrip("/")
    store.mkdir(parents=True)
    store.chmod(0o1775)
    if user is not None:
        os.chown(store, 0, user.gid)
    etc = root / "etc"
    _mkdir(etc, 0o755)
    if id_range:
        build_users.chown_to(user, etc)
    uid, gid = (0, 0) if id_range else (SANDBOX_UID, SANDBOX_GID)
    (etc / "passwd").write_text(sandbox_passwd(uid, gid, settings.sandbox_build_dir))
    (etc / "group").write_text(sandbox_group(gid))
    dev = root / "dev"
    _mkdir(dev, 0o755)
    (dev / "fd").symlink_to("/proc/self/fd")
    for i, name in enumerate(("stdin", "stdout", "stderr")):
        (dev / name).symlink_to(f"/proc/self/fd/{i}")
    return BuildPaths(top, tmp, chroot_parent, root)


def _sandbox_store_paths(settings: BuildSettings, store_dir: str) -> set[str]:
    """``toStorePath`` of each ``sandbox-paths`` source that ``isInStore``."""
    prefix = f"{store_dir}/"
    return {
        prefix + p.source.removeprefix(prefix).split("/", 1)[0]
        for p in settings.sandbox_paths
        if p.source.startswith(prefix) and len(p.source) > len(prefix)
    }


def _binds(
    engine: StoreEngine,
    paths: BuildPaths,
    inputs: set[StorePath],
    sandbox_closure: set[StorePath],
    settings: BuildSettings,
    sandboxed: bool,
    required_features: Collection[str],
    outputs: Iterable[StorePath],
) -> list[tuple[str, str, bool]]:
    """``pathsInChroot``: ``sandbox-paths`` and the closure of its store paths, the build directory, the input
    closure and ``/dev`` (``enterChroot``), without *outputs*, the paths this build writes.

    NIX-DEFECT (#23): ``build/derivation-building-goal.cc:957`` binds each path of
    the ``sandbox-paths`` closure from its store path, and the chroot builder
    translates only the inputs (``unix/build/chroot-derivation-builder.cc:54``).
    In a store at ``?root=`` the source is absent and the build fails. pynixd
    binds the real path, as for the inputs; Lillecarl/nix#392 holds the report.

    NIX-DEVIATION (#27): ``linux-derivation-builder.cc:755`` binds ``/dev/kvm`` into every build of a store that has
    the feature ``kvm``. pynixd binds it only into a build that requires ``kvm``: whoever opens the device reaches
    the kernel's KVM code, and one builder serves many clients. The cost: a build that uses KVM and does not say so
    runs without it. ``extra-sandbox-paths = /dev/kvm`` gives it to every build again. To reverse: a package set
    whose builds need the device and do not require the feature.
    ``tests/unit/test_sandbox_kvm.py`` holds the rule.
    """
    root = paths.root
    if root is None:
        raise ValueError("a build without the chroot binds nothing")
    binds: dict[str, tuple[str, bool]] = {p.target: (p.source, p.optional) for p in settings.sandbox_paths}
    for path in sandbox_closure:
        binds[str(path)] = (str(engine.files_of(path)), False)
    binds[settings.sandbox_build_dir] = (str(paths.tmp), False)
    for path in inputs:
        binds[str(path)] = (str(engine.files_of(path)), False)
    # `chroot-derivation-builder.cc:62`: a rebuild of a path that `sandbox-paths` needs, such as `/bin/sh`'s.
    for path in outputs:
        binds.pop(str(path), None)
    if "/dev" not in binds:
        for name in DEV_FILES:
            binds.setdefault(name, (name, False))
        if "kvm" in settings.system_features and "kvm" in required_features:
            if Path(KVM_DEVICE).exists():
                binds.setdefault(KVM_DEVICE, (KVM_DEVICE, False))
            else:
                _log.warning("kvm_feature_without_device", device=KVM_DEVICE)
    if not sandboxed:
        (root / "etc/nsswitch.conf").write_text(NETWORK_NSSWITCH)
    else:
        (root / "etc/hosts").write_text(SANDBOX_HOSTS)
    return [(target, source, optional) for target, (source, optional) in sorted(binds.items())]


def _write_builder_files(tmp: Path, files: Mapping[str, bytes], user: build_users.BuildUser | None) -> None:
    """``writeBuilderFile`` (``unix-derivation-builder.cc:832``): the build user owns each, so stdenv may chmod it.

    The directory is the build user's: a file or link that is there already fails the build, and the owner changes
    through the descriptor.
    """
    for name, contents in files.items():
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
        with open(os.open(tmp / name, flags, 0o666), "wb") as file:
            file.write(contents)
            if user is not None:
                os.fchown(file.fileno(), user.uid, user.gid)


async def _end_processes(user: build_users.BuildUser, helpers: Helpers | None) -> None:
    """``killUser`` (``processes.cc:160``): end every process of *user*."""
    if user.uid == 0:
        # Nix asserts it (`processes.cc:179`). No allocator hands out root; as root, `kill(-1)` ends the machine.
        raise build_users.BuildUserError("uid 0 is no build user: its processes are the machine's")
    if helpers is not None and not DARWIN and await helpers.kill_user(user.uid):
        return
    argv = [sys.executable, "-I", "-S", str(Path(__file__).with_name("kill_user.py")), str(user.uid)]
    with anyio.CancelScope(shield=True):
        ended = await anyio.run_process(argv, check=False)
    if ended.returncode != 0:
        raise build_users.BuildUserError(
            ended.stderr.decode(errors="replace").strip() or f"cannot kill processes for uid '{user.uid}'"
        )


async def _take_user(take: Callable[[], build_users.BuildUser | None]) -> build_users.BuildUser:
    """Wait until *take* gives a user (``waitForAWhile``), and for at most :data:`BUSY_SECONDS` without a break while
    only processes of others are in the way."""
    busy_since: float | None = None
    while True:
        try:
            if (user := await anyio.to_thread.run_sync(take)) is not None:
                return user
            busy_since = None
        except build_users.BuildUsersBusyError as e:
            now = time.monotonic()
            if busy_since is None:
                busy_since = now
                _log.warning("build_user_busy", error=str(e))
            elif now - busy_since > BUSY_SECONDS:
                raise
        await anyio.sleep(USER_POLL_SECONDS)


async def _await_gone(uid: int) -> None:
    """Return once no process has *uid*, for at most :data:`GONE_SECONDS`. A poll: the kernel tells nobody."""
    with anyio.move_on_after(GONE_SECONDS):
        while build_users.has_processes(uid):
            await anyio.sleep(GONE_POLL_SECONDS)


def _write_spec(spec_file: Path, text: str) -> None:
    """0600: without the chroot the build user can reach the top directory, and the job may hold a netrc."""
    with open(os.open(spec_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as job:
        job.write(text)


def _network_files(settings: BuildSettings, binds: list[tuple[str, str, bool]]) -> list[tuple[str, str, bool]]:
    """The host files a fixed-output build reads to reach the network, as ``(target, source, optional)``.

    ``sandbox-paths`` wins over each: a target it binds already is left out.
    """
    taken = {target for target, _, _ in binds}
    files = [(name, os.path.realpath(name), False) for name in ("/etc/resolv.conf", "/etc/services", "/etc/hosts")]
    files = [file for file in files if os.path.exists(file[0])]
    # `linux-derivation-builder.cc:793`: a fixed-output build reads the CA file a fetch would.
    ca_file = settings.transfer.ssl_cert_file
    if ca_file and os.path.exists(ca_file):
        files.append(("/etc/ssl/certs/ca-certificates.crt", os.path.realpath(ca_file), True))
    return [file for file in files if file[0] not in taken]


async def _export_references(
    engine: StoreEngine, requests: Mapping[str, Sequence[StorePath]], inputs: set[StorePath]
) -> dict[str, list[ValidPathInfo]]:
    """``Store::exportReferences`` (``store-api.cc:830``) of each name's paths, sorted as a ``StorePathSet``."""
    exported: dict[str, list[ValidPathInfo]] = {}
    for name, requested in requests.items():
        for path in requested:
            if path not in inputs:
                raise BuildFailure(
                    BuildResultStatus.INPUT_REJECTED,
                    f"cannot export references of path '{magenta(path)}' because it is not in the input closure "
                    "of the derivation",
                )
        paths = await engine.query_closure(str(p) for p in requested)
        outputs: set[StorePath] = set()
        for drv_path in sorted(p for p in paths if p.is_derivation()):
            drv = await engine.read_derivation(str(drv_path))
            if drv is None:
                raise ValueError(f"cannot read derivation '{drv_path}'")
            for output in drv.outputs:
                if not output.path:
                    raise PlainError("exportReferences on CA derivations is not yet implemented")
                outputs.add(StorePath(output.path))
        # `computeFSClosure` throws `InvalidPath` where `query_closure` drops the path.
        if missing := sorted(outputs - await engine.query_valid_paths(str(p) for p in outputs)):
            raise PlainError(f"path '{magenta(missing[0])}' is not valid")
        paths |= await engine.query_closure(str(p) for p in sorted(outputs))
        exported[name] = sorted(
            await engine.query_path_infos(str(p) for p in sorted(paths)), key=lambda info: info.path
        )
    return exported


def _optimise(real_store_dir: Path, links_dir: Path, names: Iterable[str]) -> list[tuple[int, str]]:
    """``LocalStore::optimisePath`` (``optimise-store.cc:331``): a fresh inode set for each path. The entries it created."""
    links_dir.mkdir(parents=True, exist_ok=True)
    stats = optimise.OptimiseStats()
    threads = native.threads()
    for name in names:
        optimise.optimise_tree(
            real_store_dir / name, real_store_dir=real_store_dir, links_dir=links_dir, stats=stats, threads=threads
        )
    return stats.created


def _sync(real_store_dir: Path, names: Iterable[str]) -> None:
    for name in names:
        sync_store_path(real_store_dir / name)


def _sign(infos: Iterable[ValidPathInfo], secret_key_files: Sequence[str]) -> None:
    """``Store::signPathInfo`` (``store-api.cc:1238``): each key file read again, a bad one fails the build."""
    keys = read_secret_keys(secret_key_files)
    for info in infos:
        fp = fingerprint(info.path, info.info.nar_hash, info.info.nar_size, info.info.references)
        for key in keys:
            info.info.sigs.add(Signature(key.sign_fingerprint(fp)))


async def build(
    engine: StoreEngine,
    drv_path: StorePath,
    drv: BasicDerivation,
    settings: BuildSettings,
    *,
    on_lines: Callable[[list[Output]], Awaitable[None]],
    realised: Callable[[], Awaitable[Mapping[str, StorePath]]],
    check: bool = False,
    repair: bool = False,
    recursive: RecursiveServer | None = None,
    actions: ActionServer | None = None,
    vm: BuildVm | DarwinBuildVm | SiblingSandbox | RunnerSandbox | None = None,
    on_usage: Callable[[BuildUsage], None] | None = None,
    sample_seconds: float = 0,
    aws_credentials: Callable[[str | None], AwsCredentials | None] | None = None,
    helpers: Helpers | None = None,
    plugins: tuple[DerivationPlugin, ...] = (),
    plugins_by_rule: tuple[str, ...] = (),
    lasting: Lasting | None = None,
    tree: SavedTree = SHARED_TREE,
    most_memory: int | None = None,
) -> LocalBuildResult:
    """Build *drv*, whose inputs are valid, and register its outputs. ``unsupported(drv)`` must be ``None``.

    *on_lines* receives the builder's output as it comes: Nix's log lines and its ``@nix`` events.
    *on_usage* receives what the builder used, once it has ended, when the helper measured it.
    In a cgroup, it holds a sample of the running build every *sample_seconds*; 0 takes none.
    *realised* asks for the path of each output the store holds a realisation for (``checkPathValidity``,
    ``derivation-building-goal.cc:1329``), under the output locks: another process may have built one meanwhile. With *check*, each output is valid, and the build
    compares what it makes with it and registers nothing new. With *repair*, an output is valid only when
    its contents match its registered hash (``derivation-building-goal.cc:1334``); the build replaces the rest.
    *recursive* serves the builder of a ``recursive-nix`` or ``builder-rpc-v0`` derivation; it must be given for one.
    *actions* serves the builder of a ``reapi`` derivation. Without it the feature is a label, as in Nix: the machine
    that declares it gives the builder its own server.
    With *vm*, a sandboxed build for the store's own system runs in a microVM, and the helper inside it.
    *aws_credentials* resolves the credentials of an AWS profile for a ``builtin:fetchurl`` of ``s3://``; it may block.
    *helpers* forks the sandbox helper of a build on the host; without it each build starts an interpreter.
    *plugins* are the derivation plugins of the build (``plugin.py``): each may refuse the build, relax the sandbox, and add
    to it. *plugins_by_rule*: the features of those that *drv* does not require itself. *lasting* gets what a plugin holds until the
    outputs are registered; the caller ends it, and says there whether the build passed. *tree* is what a rule says about the saved
    tree of ``impure-cache``.
    *most_memory* is the most bytes that the build has together. Only a cgroup of this machine holds a build to it, so a
    build that runs elsewhere, or gets no cgroup, fails.
    """
    layout = engine.layout
    store_dir = str(layout.store_dir)
    drv_name = drv_path.base_name().removesuffix(".drv")
    external = external_builder(drv, settings)
    relocated = layout.store_dir != layout.real_store_dir
    # A Linux build on a Mac: the helper in the guest is Linux's, and its job is the one Linux's builder gets.
    linux_guest = in_linux_guest(drv, settings, vm)
    darwin_host = DARWIN and not linux_guest
    if linux_guest and isinstance(vm, BuildVm):
        # A Mac's `sandbox-paths` are darwin's (`/usr/lib`, `/private/tmp`, ...): bound in a Linux chroot,
        # `/private/tmp` hides a test store's paths under it. A Linux build gets Linux's default instead, and
        # so for `allowed-impure-host-deps`.
        shell = () if vm.sandbox_shell is None else (SandboxPath("/bin/sh", str(vm.sandbox_shell), False),)
        settings = replace(settings, sandbox_paths=shell, allowed_impure_host_deps=())
    # NIX-DEVIATION (#27): a Mac's `sandbox` setting is for darwin builds; Nix's Linux builder has its own
    # nix.conf, whose default is the sandbox. The build VM runs a sandboxed build only, so a Linux build always
    # gets the sandbox. Measure how many Linux builds on a Mac need `__noChroot` to reverse it.
    use_sandbox = linux_guest or uses_sandbox(drv, settings, relocated=relocated)
    # The runner container is the sandbox: no chroot here, and `/build`. Its builder writes into a store of its own,
    # the chroot `runner.root`, from which the outputs move into this one, as Nix's chroot builder moves them.
    runner = vm if isinstance(vm, RunnerSandbox) else None
    # `ExternalDerivationBuilder` is a `DerivationBuilderImpl`: no chroot, whatever `sandbox` says.
    chroot = external is None and use_sandbox and not darwin_host and runner is None
    impure = any(o.kind is OutputKind.IMPURE for o in drv.outputs.values())
    locks = [PathLock(path) for path in output_locks(drv_path, drv, layout)]
    await acquire_all(locks)
    paths: BuildPaths | None = None
    user: build_users.BuildUser | None = None
    # Nix deletes the build directory only after a build that succeeded (`cleanupBuild(true)`, `:246`).
    built = False
    # `derivation-building-goal.cc:496`, `:854`: the output locks' files go only once each output is valid.
    settled = False
    redirected: dict[StorePath, StorePath] = {}
    times = OutputTimes()
    ended: float | None = None
    try:
        known = known_paths(drv, await realised(), drv_name)
        by_file = {lock.path: lock for lock in locks}
        # A realised path: Nix takes no lock on it, but pynixd repairs one in place.
        found = [PathLock(real) for real in sorted({layout.real_path(p) for p in known.values()} - by_file.keys())]
        await acquire_all(found)
        locks.extend(found)
        by_file |= {lock.path: lock for lock in found}
        held = {path: by_file[layout.real_path(path)] for path in known.values()}
        if build_users.use_build_users(settings.build_users_group, settings.auto_allocate_uids):
            auto = settings.auto_allocate_uids
            if (refused := _user_refusal(settings, auto=auto)) is not None:
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(refused))
            pool = build_users.pool_dir(layout.state_dir, layout.relocated, auto=auto)
            # `getBuildUser`: the chroot builder allocates in a user namespace (`linux-derivation-builder.cc:443`).
            take = (
                functools.partial(
                    build_users.acquire_auto,
                    pool,
                    settings.build_users_group,
                    start_id=settings.start_id,
                    id_count=settings.id_count,
                    user_namespace=chroot,
                    # `DerivationBuilderImpl::getBuildUser` (`derivation-builder.cc:270`), which the external one keeps.
                    ids=(
                        build_users.IDS_PER_BUILD
                        if "uid-range" in drv.required_system_features and external is None and not darwin_host
                        else 1
                    ),
                )
                if auto
                else functools.partial(build_users.acquire, pool, settings.build_users_group)
            )
            try:
                user = await _take_user(take)
                if DARWIN:
                    # `prepareUser` (`unix-derivation-builder.cc:259`): before the user gets any file of this build.
                    await _end_processes(user, helpers)
            except build_users.BuildUserError as e:
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(str(e)))
        # `PathStatus` (`derivation-building-goal.cc:1340`): *present* is valid or corrupt, *valid* only valid.
        # NIX-DEFECT (#23): `checkPathValidity` (`derivation-building-goal.cc:1356`) gives an output with a
        # realisation `Valid` whenever its path is, so with `ca-derivations` a repair never checks its contents,
        # says "someone beat us to it", and repairs nothing. pynixd checks every known path, realised or not, and
        # repairs it. Lillecarl/nix#400.
        present = {path for path in known.values() if await engine.is_valid_path_uncached(str(path))}
        valid = {path for path in present if not repair or await engine.contents_good(str(path))}
        repairing = repair and BUILDER_RPC in drv.required_system_features
        if BUILDER_RPC in drv.required_system_features:
            # NIX-DEFECT (#23): `acquireResources` (`derivation-building-goal.cc:421`) locks each known output, and
            # the builder's own add of it locks the same path (`local-store.cc:1314`): a fixed output, or one
            # repaired, waits for itself forever. The builder never writes to an output path, so pynixd lets go of
            # each one that is not valid. Lillecarl/nix#415.
            await release_locks((lock for path, lock in held.items() if path not in valid), delete=False)
        if len(known) == len(drv.outputs) and valid == set(known.values()) and not check:
            settled = True
            return LocalBuildResult(BuildResultStatus.ALREADY_VALID, paths=known)
        # `tryToBuild` finds the outputs invalid first, then `makeDerivationBuilder` and `startBuild` throw.
        refused = _enforcement_refusal(drv_path, drv, settings, use_sandbox=use_sandbox, external=external is not None)
        if refused is not None:
            return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(refused))
        if external is not None:
            refused = None if settings.external_builders_feature else missing_feature("external-builders")
        else:
            refused = _builder_refusal(
                drv_path, drv, settings, use_sandbox=use_sandbox, relocated=relocated, darwin_host=darwin_host
            ) or _chroot_refusal(drv, settings, user, chroot=chroot)
        if refused is not None:
            return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(refused))
        # `derivation-building-goal.cc:503`: an output on disk that is not valid goes before the build.
        for path in known.values():
            if path not in valid:
                await anyio.to_thread.run_sync(delete_path, layout.real_path(path))
        scratch = scratch_paths(drv_path, drv, known, present, chroot=chroot or runner is not None, store_dir=store_dir)
        redirected = {path: scratch[name] for name, path in known.items() if path != scratch[name]}
        for path in redirected.values():
            await anyio.to_thread.run_sync(delete_path, layout.real_path(path))
        # A floating output builds at a fixed fallback path, and a build killed mid-way leaves it in the store: Nix
        # then fails every later build of the derivation (Lillecarl/nix#433, #1400). The lock is for a pynixd older
        # than nixidae/nixidae#2318, which takes this one alone.
        floating = [PathLock(layout.real_path(scratch[name])) for name in drv.outputs if name not in known]
        await acquire_all(floating)
        locks.extend(floating)
        for lock in floating:
            await anyio.to_thread.run_sync(delete_path, lock.path)
        inputs = await engine.query_closure(sorted(str(p) for p in drv.input_srcs))
        # NIX-DEFECT (#23): `build/derivation-building-goal.cc:979` catches `InvalidPath`, but `computeFSClosure` has put
        # the path in the closure by then, so Nix binds a store path that is not valid in this store: its own shell's,
        # in a store at `?root=`. pynixd binds valid paths alone; `/bin/sh` itself is there in both
        # (nixidae/nixidae#2294).
        sandbox_closure = await engine.query_closure(sorted(_sandbox_store_paths(settings, store_dir)))
        if chroot or runner is not None:
            wanted = darwin.string_set_attr(drv.env, "__impureHostDeps") or []
            try:
                check_build_dir(settings.sandbox_build_dir, store_dir)
                impure_paths = impure_host_paths(str(drv_path), wanted, settings.allowed_impure_host_deps)
            except ValueError as e:
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(str(e)))
            # After the closure of `sandbox-paths`, which has no such path in it.
            host_paths = tuple(SandboxPath(path, path, optional=True) for path in impure_paths)
            settings = replace(settings, sandbox_paths=(*settings.sandbox_paths, *host_paths))
        try:
            exported = await _export_references(engine, export_requests(drv.env, store_dir), inputs)
        except BuildFailure as e:
            return LocalBuildResult(e.status, e.message)
        except PlainError as e:
            return LocalBuildResult(BuildResultStatus.MISC_FAILURE, str(e), raised=True)
        try:
            paths = await anyio.to_thread.run_sync(
                functools.partial(
                    _prepare,
                    engine,
                    drv_path,
                    settings,
                    user,
                    chroot=chroot,
                    top=None if runner is None else runner.top,
                )
            )
        except build_users.BuildUserError as e:
            return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(str(e)))
        fixed = any(o.kind is OutputKind.CA_FIXED for o in drv.outputs.values())
        sandboxed = not (fixed or impure)
        shape = SandboxShape.of(plugin.shape(drv) for plugin in plugins)
        # `sandboxed` stays the derivation type's (`isSandboxed`), which decides its environment; a plugin's network
        # changes what the sandbox gives, as a fixed-output build's does, and makes a failure transient.
        networked = not sandboxed or shape.network
        darwin_spec: DarwinSpec | None = None
        if darwin_host and external is None:
            # `DarwinDerivationBuilder::prepareSandbox` (`darwin-derivation-builder.cc:36`), with or without the sandbox.
            defaults = {p.target: (p.source, p.optional) for p in settings.sandbox_paths} | {
                str(p): (str(p), False) for p in sandbox_closure
            }
            try:
                in_sandbox = darwin.paths_in_sandbox(
                    defaults,
                    str(paths.tmp),
                    store_dir,
                    str(drv_path),
                    darwin.string_set_attr(drv.env, "__impureHostDeps") or [],
                    list(settings.allowed_impure_host_deps),
                )
            except ValueError as e:
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(str(e)))
            darwin_spec = {
                "sandbox": use_sandbox,
                "paths": [(target, source, optional) for target, (source, optional) in sorted(in_sandbox.items())],
                "inputs": sorted(str(p) for p in inputs),
                "scratch": [str(scratch[name]) for name in sorted(scratch)],
                "store_dir": store_dir,
                "network": not sandboxed,
                "log_violations": settings.darwin_log_sandbox_violations,
                "additional_profile": darwin.additional_profile(drv.env),
                "build_top": str(paths.tmp),
                "allow_local_networking": darwin.allow_local_networking(drv.env),
                "platform": drv.platform,
            }
        rewrites = output_rewrites(scratch, redirected)
        # `tmpDirInSandbox` (`external-derivation-builder.cc:22`): an external builder's environment names `/build`.
        if chroot:
            build_dir = settings.sandbox_build_dir
        else:
            build_dir = SANDBOX_BUILD_DIR if external is not None or runner is not None else str(paths.tmp)
        make_env = functools.partial(
            build_env,
            drv.env,
            outputs=drv.outputs,
            store_dir=store_dir,
            build_cores=settings.build_cores,
            rewrites=rewrites,
            fixed_output=fixed,
            sandboxed=sandboxed,
            # NIX-DEVIATION (#27): `initEnv` (`unix/build/derivation-builder.cc:692`) takes an impure variable from the
            # daemon's environment. Central writes the runner's environment before the controller runs, so a
            # runner build gets `impure-env` alone. Measure which fetchers read a variable from the environment.
            impure_source=dict(settings.impure_env) if runner is not None else {**os.environ, **settings.impure_env},
            exported=exported,
            build_dir=build_dir,
        )
        env = await off_loop(text_size(drv.env), make_env)
        await anyio.to_thread.run_sync(_write_builder_files, paths.tmp, env.files, user)
        # A builtin finds no `out` in `ctx.outputs` and fails in its own words (`derivation-builder.cc:999`).
        builtin_out = str(scratch["out"]) if "out" in scratch else None
        fetch = (
            await anyio.to_thread.run_sync(_fetch_spec, drv, settings, builtin_out, build_dir, aws_credentials)
            if drv.builder == "builtin:fetchurl"
            else None
        )
        # `getUIDCount() != 1`: the builder is root over the whole slot (`linux-derivation-builder.cc:430`).
        id_range = user is not None and user.count != 1
        spec: ChildSpec = {
            "builder": drv.builder,
            "args": [rewrite_strings(arg, rewrites) for arg in drv.args],
            "env": env.variables,
            "chroot": chroot,
            "root": "" if paths.root is None else str(paths.root),
            "binds": (
                await anyio.to_thread.run_sync(
                    _binds,
                    engine,
                    paths,
                    inputs,
                    sandbox_closure,
                    settings,
                    not networked,
                    drv.required_system_features,
                    scratch.values(),
                )
                if chroot
                else []
            ),
            "private_network": not networked,
            "host_sys": shape.network,
            "reapi_handoff": None,
            "pid_namespace": True,
            "sandbox_uid": 0 if id_range else SANDBOX_UID,
            "sandbox_gid": 0 if id_range else SANDBOX_GID,
            "work_dir": build_dir if external is None else str(paths.tmp),
            "shm_size": settings.sandbox_shm_size,
            # Linux's: `PR_SET_NO_NEW_PRIVS` and seccomp. darwin's profile denies setuid and setgid files itself.
            "no_new_privileges": not settings.allow_new_privileges and external is None and not darwin_host,
            "filter_syscalls": settings.filter_syscalls
            and shape.filter_syscalls
            and external is None
            and not darwin_host,
            "require_drop_groups": settings.require_drop_supplementary_groups,
            "fetchurl": fetch,
            "buildenv": _buildenv_spec(drv, builtin_out) if drv.builder == "builtin:buildenv" else None,
            "unpack_channel": (
                {
                    "out": builtin_out,
                    "channel_name": _builtin_env(drv).get("channelName"),
                    "src": _builtin_env(drv).get("src"),
                }
                if drv.builder == "builtin:unpack-channel"
                else None
            ),
            "store_dir": store_dir,
            "usage_file": str(paths.top / USAGE_NAME),
            "cgroup": None,
            "cgroup_report": False,
            "sample_seconds": 0,
            "build_user": None if user is None else (user.uid, user.gid),
            "build_groups": [] if user is None else list(user.groups),
            "stack_limit": STACK_AT_START,
            "build_ids": 1 if user is None else user.count,
            "external": None,
            "system": drv.platform,
            "id_range": id_range,
            "darwin": darwin_spec,
        }
        # `startBuild` (`derivation-builder.cc:465`): only a build that rewrites hashes, one without the chroot.
        if not chroot and await anyio.Path(HOME_DIR).exists():
            return LocalBuildResult(
                BuildResultStatus.MISC_FAILURE,
                show_error(
                    f"home directory {magenta(chr(34) + HOME_DIR + chr(34))} exists; please remove it to assure "
                    "purity of builds without sandboxing"
                ),
            )
        # `startDaemon` (`derivation-builder.cc:787`; `unix-derivation-builder.cc:674` of Nix master) requires the
        # feature before it starts the builder: dynamic-derivations for builder-rpc-v0, else recursive-nix.
        if BUILDER_RPC in drv.required_system_features:
            if any(o.kind is OutputKind.INPUT_ADDRESSED for o in drv.outputs.values()):
                # `startBuild` (`unix-derivation-builder.cc:355`), for a derivation that `checkInvariants` passed.
                return LocalBuildResult(
                    BuildResultStatus.MISC_FAILURE,
                    show_error("The builder-rpc-v0 feature may only be used with content-addressing derivations"),
                )
            if any(o.kind is OutputKind.IMPURE for o in drv.outputs.values()):
                # NIX-DEFECT (#23): `startBuild` (`unix-derivation-builder.cc:355`) passes an impure derivation, and
                # `checkSubmittedOutputs` asserts each output is fixed or floating (`derivation-builder-impl.cc:744`),
                # so the worker aborts after the build. pynixd refuses it before the build; Lillecarl/nix#417.
                return LocalBuildResult(
                    BuildResultStatus.MISC_FAILURE,
                    show_error("The builder-rpc-v0 feature may not be used with impure derivations"),
                )
            if not settings.dynamic_derivations:
                return LocalBuildResult(
                    BuildResultStatus.MISC_FAILURE, show_error(missing_feature("dynamic-derivations"))
                )
        elif "recursive-nix" in drv.required_system_features and not settings.recursive_nix:
            return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(missing_feature("recursive-nix")))
        serving = actions if REAPI in drv.required_system_features else None
        if serving is not None and not (chroot and sandboxed):
            return LocalBuildResult(
                BuildResultStatus.MISC_FAILURE,
                show_error(f"the {magenta(REAPI)} feature needs a sandboxed build, whose inputs bound its actions"),
            )
        if external is not None:
            # `startChild` (`external-derivation-builder.cc:33`); builder-rpc-v0 starts the same daemon.
            for feature in ("recursive-nix", BUILDER_RPC):
                if feature in drv.required_system_features:
                    return LocalBuildResult(
                        BuildResultStatus.MISC_FAILURE,
                        show_error(f"'{feature}' is not supported yet by external derivation builders"),
                    )
            job = await anyio.to_thread.run_sync(
                _write_external_job, paths, drv, spec, inputs, scratch, layout.real_store_dir, store_dir, user
            )
            spec["external"] = [external.program, *external.args, str(job)]
        start = int(time.time())
        # Past 1 MiB a file-backed map, not the heap. A return that skips `close` below drops the last reference,
        # and the map and its file close with it.
        log = LiveLog()
        lines = BuildLog(settings.log_lines)

        async def keep(piece: bytes) -> None:
            log.append(piece)
            await on_lines(lines.feed(piece))

        async def say(text: str) -> None:
            if ended is None:
                await keep(f"{text}\n".encode())
            else:
                await on_lines([text])

        control: socket.socket | None = None
        restriction: RestrictionContext | None = None
        submitting = BUILDER_RPC in drv.required_system_features
        site, elsewhere = choose_site(
            drv,
            settings,
            vm,
            chroot=chroot,
            sandboxed=not networked,
            user=user,
            real_store_dir=layout.real_store_dir,
            visible=frozenset(inputs | sandbox_closure),
            darwin_sandbox=darwin_spec is not None and use_sandbox,
            outputs=[str(layout.real_path(scratch[name])) for name in sorted(scratch)],
        )
        if elsewhere is not None:
            _log.debug("build_site_host", drv=str(drv_path), reason=elsewhere)
        plugin_build = PluginBuild(
            drv_path,
            drv,
            user,
            on_host=chroot and isinstance(site, HostSite),
            env=dict(spec["env"]),
            targets=[target for target, _, _ in spec["binds"]],
            lasting=lasting,
            say=say,
            synced=settings.fsync_store_paths or syncs_each_path(engine, await engine.settings()),
            ca_file=settings.transfer.ssl_cert_file,
            tree=tree,
        )
        # What a rule asks for is wrong on each machine: a `MiscFailure` would try the next one, and rent it.
        by_rule = bool(plugins_by_rule) or tree != SHARED_TREE
        refused_status = BuildResultStatus.PERMANENT_FAILURE if by_rule else BuildResultStatus.MISC_FAILURE
        if plugins_by_rule and (external is not None or not plugin_build.on_host):
            names = " and ".join(f"'{feature}'" for feature in plugins_by_rule)
            return LocalBuildResult(refused_status, show_error(f"{NO_PLUGIN_FROM_A_RULE} {names}"))
        for plugin in plugins:
            if (refused := plugin.refusal(plugin_build)) is not None:
                return LocalBuildResult(refused_status, show_error(refused))
        async with contextlib.AsyncExitStack() as stack:
            added: list[SandboxAdditions] = []
            for plugin in plugins:
                try:
                    additions = await stack.enter_async_context(plugin.prepare(plugin_build))
                    if both := next(filter(None, (additions.clash(other) for other in added)), None):
                        raise PluginError(f"another plugin of this build adds {both} too")
                except Exception as e:
                    # Deployment code that fails, as a failing hook program fails the build (`derivation-building-goal.cc:1105`).
                    _log.exception("build_plugin_failed", drv=str(drv_path), plugin=plugin.name)
                    status = refused_status if isinstance(e, PluginError) else BuildResultStatus.MISC_FAILURE
                    return LocalBuildResult(status, show_error(f"the plugin {plugin.name} failed: {e}"))
                added.append(additions)
                spec["binds"] = [*spec["binds"], *((b.target, str(b.source), False) for b in additions.binds)]
                spec["env"].update(additions.env)
                _log.info("build_plugin", drv=str(drv_path), plugin=plugin.name, network=shape.network)
            if submitting or "recursive-nix" in drv.required_system_features:
                if recursive is None:
                    raise ValueError("a recursive-nix or builder-rpc-v0 build needs a server for its builder")
                spec["env"]["NIX_REMOTE"] = f"unix://{build_dir}/{SOCKET_NAME}"
                endpoint = await site.endpoint(
                    stack,
                    paths,
                    inputs,
                    engine.files_of,
                    submitting=submitting,
                    repairing=repairing,
                    user=user,
                )
                restriction, control = endpoint.restriction, endpoint.control
                await stack.enter_async_context(recursive(endpoint.listener, restriction))
                stack.callback(restriction.close)
            if serving is not None:
                spec["env"]["REAPI_SOCKET"] = f"{build_dir}/{REAPI_SOCKET_NAME}"
                listener = await anyio.to_thread.run_sync(listen, paths.tmp / REAPI_SOCKET_NAME)
                await anyio.to_thread.run_sync(build_users.chown_to, user, paths.tmp / REAPI_SOCKET_NAME)
                handoff: socket.socket | None = None
                if isinstance(site, HostSite) and spec["chroot"] and spec["private_network"]:
                    at = paths.top / REAPI_HANDOFF_NAME
                    handoff = await anyio.to_thread.run_sync(listen, at)
                    await anyio.to_thread.run_sync(build_users.chown_to, user, at)
                    spec["reapi_handoff"] = str(at)
                    spec["env"]["REAPI_ADDRESS"] = f"127.0.0.1:{REAPI_PORT}"
                await stack.enter_async_context(serving(listener, frozenset(inputs), drv_path, handoff))
            if (refused := site.refusal()) is not None:
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, refused)
            if chroot and networked and paths.root is not None:
                files = await anyio.to_thread.run_sync(_network_files, settings, spec["binds"])
                spec["binds"] = [*spec["binds"], *await anyio.to_thread.run_sync(site.host_files, paths.root, files)]
            await site.start(stack, paths)
            if (refused := site.refusal()) is not None:
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, refused)
            if most_memory is not None and (external is not None or not isinstance(site, HostSite)):
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(NO_MEMORY_LIMIT))
            try:
                cgroup = await stack.enter_async_context(build_cgroup.build_cgroup(most_memory))
            except build_cgroup.MemoryLimitError as e:
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(str(e)))
            if most_memory is not None and cgroup is None:
                return LocalBuildResult(BuildResultStatus.MISC_FAILURE, show_error(NO_MEMORY_LIMIT))
            spec["cgroup"] = None if cgroup is None else str(cgroup)
            if cgroup is None and (parent := build_cgroup.placed()) is not None:
                # Elsewhere it would run with the weight of pynixd.
                return LocalBuildResult(
                    BuildResultStatus.MISC_FAILURE, show_error(f"no cgroup for the build in '{parent}'")
                )
            if id_range and user is not None:
                # `prepareBuild` (`linux-derivation-builder.cc:449`): a build of many ids needs its own cgroup,
                # which its root manages (`:499`).
                if cgroup is None:
                    return LocalBuildResult(
                        BuildResultStatus.MISC_FAILURE, show_error("cannot determine the cgroups file system")
                    )
                owned = (cgroup, cgroup / "cgroup.procs", cgroup / "cgroup.threads")
                await anyio.to_thread.run_sync(build_users.chown_each, user, owned)
            site.configure(spec, sample_seconds)
            samples: list[UsageSample] = []
            sampler = await stack.enter_async_context(anyio.create_task_group())
            stack.callback(sampler.cancel_scope.cancel)
            if cgroup is not None and sample_seconds > 0 and site.samples_on_host:
                sampler.start_soon(build_cgroup.sample_every, cgroup, sample_seconds, samples)

            def running(pid: int) -> contextlib.AbstractContextManager[None]:
                main_uid = os.getuid() if user is None else user.uid
                build = ActiveBuild(pid, main_uid, cgroup, start, drv_path.name, in_vm=not site.samples_on_host)
                return engine.active_builds.running(build)

            # An external builder, and darwin's helper after its profile, end the set-up with `\2`.
            handshake = external is not None or darwin_spec is not None
            failure = await _run(
                paths,
                spec,
                settings,
                drv_path,
                keep,
                site,
                control,
                cgroup,
                user,
                running,
                handshake=handshake,
                recursive=restriction is not None,
                helpers=helpers,
            )
            # Not `sampler.cancel_scope.cancel()` here: this body runs in that scope, and the read below would be
            # cancelled too. The stack's callback stops the sampler on the way out.
            try:
                usage = await site.usage(paths, cgroup, tuple(samples))
            except OSError as e:
                # The end of the build is known, and says more than this error: the service stopped (`stopped_service`).
                if cgroup is None or not build_cgroup.gone(e):
                    raise
                _log.warning("build_usage_gone", drv=str(drv_path), cgroup=str(cgroup))
                usage = None
        if on_usage is not None and usage is not None:
            on_usage(replace(usage, cores=settings.build_cores))
        if restriction is not None:
            # The paths the builder added may be referenced (`derivation-builder.cc:1434`).
            inputs |= restriction.added
        stop = int(time.time())
        ended = time.monotonic()
        # Nix flushes at the builder's end of file, which a timeout never reaches.
        if not (isinstance(failure, BuildFailure) and failure.status is BuildResultStatus.TIMED_OUT):
            await on_lines(lines.flush())
        # Empty too: `openLogFile` (`derivation-building-goal.cc:793`) makes the file before a line arrives,
        # and none without `keep-build-log` (`:1184`).
        try:
            if settings.keep_build_log:
                await engine.add_build_log(drv_path.name, log.pieces())
        finally:
            log.close()
        if failure is not None and most_memory is not None and usage is not None and usage.own_limit_hits > 0:
            # No log tail, and never transient: a tail with "Killed" reads as a fault of the machine
            # (`execution.machine_fault`), and another machine has the same limit.
            return LocalBuildResult(
                BuildResultStatus.PERMANENT_FAILURE,
                memory_limit_message(drv_path, most_memory, settings.build_cores),
                start,
                stop,
            )
        if isinstance(failure, BuilderFailed):
            disk_full = await anyio.to_thread.run_sync(_disk_full, layout.real_store_dir, paths.top)
            failure = BuildFailure(
                BuildResultStatus.TRANSIENT_FAILURE if networked or disk_full else BuildResultStatus.PERMANENT_FAILURE,
                builder_failure_message(drv_path, drv, failure.reason, list(lines.tail), settings, disk_full=disk_full),
            )
        if failure is not None:
            return LocalBuildResult(failure.status, failure.message, start, stop)
        if restriction is not None and restriction.submitting:
            submitted = await _check_submitted(
                engine, drv_path, drv, restriction.submitted, start, stop, known=known if check else None
            )
            built = submitted.status is BuildResultStatus.BUILT
            return submitted
        try:
            collected = await anyio.to_thread.run_sync(
                lambda: collect_outputs(
                    drv_path,
                    drv.outputs,
                    scratch=scratch,
                    known=known,
                    drv_name=drv_name,
                    chroot_root=runner.root if runner is not None else Path("/") if paths.root is None else paths.root,
                    real_store_dir=layout.real_store_dir,
                    store_dir=store_dir,
                    input_paths=inputs,
                    # `derivation-builder.cc:1131`: a check looks at every output.
                    valid=set() if check else valid,
                    discard=discarded_references(drv.env),
                    check=check,
                    repair=repair,
                    build_uids=None if user is None else (user.uid, user.last_uid),
                    fresh=not chroot,
                    positions=engine.hashes_self_reference_positions,
                    times=times,
                )
            )
        except BuildFailure as e:
            return LocalBuildResult(e.status, e.message, start, stop)
        except PlainError as e:
            return LocalBuildResult(BuildResultStatus.MISC_FAILURE, str(e), raised=True)
        if not check:
            await engine.db.nix.sync_deletes(str(info.path) for info in collected.infos.values())
            try:
                await place_outputs(
                    drv_path,
                    collected,
                    repair=repair,
                    is_valid=lambda path: engine.is_valid_path_uncached(str(path)),
                )
            except BuildFailure as e:
                return LocalBuildResult(e.status, e.message, start, stop)
        try:
            if check:
                compared = await _compare(
                    engine,
                    drv_path,
                    drv,
                    collected,
                    settings,
                    known,
                    start,
                    stop,
                    user=user,
                    tmp=paths.tmp,
                    on_lines=on_lines,
                )
                built = compared.status is BuildResultStatus.BUILT
                return compared
            # `registerOutputs` (`derivation-builder.cc:1600`) skips an output that is valid already.
            with anyio.CancelScope(shield=repair):
                fresh = [
                    info.path.name
                    for info in collected.infos.values()
                    if not await engine.is_valid_path_uncached(str(info.path))
                ]
            deferred = [f"{store_dir}/{name}" for name in fresh] if settings.auto_optimise_store else []
            later = bool(deferred) and engine.optimiser is not None
            placed = {f"{store_dir}/{name}": layout.real_store_dir / name for name in fresh}
            linked: list[tuple[int, str]] = []
            async with one_unit(engine, placed, repair=repair):
                if settings.auto_optimise_store and not later:
                    started = time.monotonic()
                    with measured(times.optimise_cpu):
                        linked = await anyio.to_thread.run_sync(
                            _optimise, layout.real_store_dir, layout.links_dir, fresh
                        )
                    times.optimise_ms = times.optimise_walk_ms = ms_since(started)
                    times.optimise_backend = native.backend()
                started = time.monotonic()
                import_settings = await engine.settings()
                repaired = syncs_repair(import_settings, repair=repair)
                synced = repaired or settings.fsync_store_paths or syncs_each_path(engine, import_settings)
                # With a repair the valid ones too: it replaced them. A file that is synced already costs microseconds.
                unsynced = [info.path.name for info in collected.infos.values()] if repaired else fresh
                if synced and unsynced:
                    # NIX-DEFECT (#23): `registerOutputs` (`derivation-builder.cc:1600`) registers an output with no
                    # `recursiveSync`, so a crash after the build can leave a valid output with lost contents; only a
                    # fixed output's copy starts its writeback (`:1417`). pynixd syncs each new output, as `add`
                    # syncs any path, before its row commits (nixidae/nixidae#1699); Lillecarl/nix#402.
                    with measured(times.sync_cpu):
                        await anyio.to_thread.run_sync(_sync, layout.real_store_dir, unsynced)
                times.sync_ms = ms_since(started)
                started = time.monotonic()
                await anyio.to_thread.run_sync(_sign, collected.infos.values(), settings.secret_key_files)
                times.sign_ms = ms_since(started)
                started = time.monotonic()
                failure = collected.failure or await check_outputs(
                    drv_path,
                    output_checks(drv.env),
                    collected.infos,
                    store_dir=store_dir,
                    path_info=lambda path: engine.query_path_info(str(path)),
                )
                times.check_ms = ms_since(started)
                if failure is not None:
                    await engine.register_valid_paths(collected.early, synced=synced, links=linked)
                    return LocalBuildResult(failure.status, failure.message, start, stop, output_times=times)
                started = time.monotonic()
                queued = deferred if later else []
                await engine.register_valid_paths(
                    collected.infos.values(), optimise=queued, synced=synced, links=linked
                )
                times.register_ms = ms_since(started)
        finally:
            await release_locks(collected.locks, delete=True)
        built = True
        made = {name: info.path for name, info in collected.infos.items()}
        return LocalBuildResult(
            BuildResultStatus.BUILT,
            "",
            start,
            stop,
            collected.infos,
            {name: out for name in drv.outputs if (out := made.get(name) or known.get(name)) is not None},
            output_times=times,
        )
    finally:
        with anyio.CancelScope(shield=True):
            started = time.monotonic()
            if paths is not None:
                # NIX-DEVIATION (#27): after a failure `ChrootDerivationBuilder::cleanupBuild`
                # (`unix/build/chroot-derivation-builder.cc:85`) moves the outputs that the build made into the store
                # directory, "for easier debugging". They are not valid there: a garbage collection deletes them, and
                # until then a name in the store holds what no build finished. pynixd deletes them with the chroot, and
                # `keep-failed` keeps the build directory. To reverse: a user who needs the outputs of a failed build,
                # which are at `$out` in the sandbox alone. `tests/functional/test_nixft_linux_sandbox.py` holds both.
                # A builtin's directory may hold privileged files, such as a copy of netrc (`:1695`).
                if settings.keep_failed and not built and not drv.builder.startswith("builtin:"):
                    try:
                        await anyio.to_thread.run_sync(paths.keep)
                    except OSError:
                        # Not raised: it would replace the build's own result, and leave its locks and its user held.
                        _log.warning("build_directory_not_kept", drv=str(drv_path), top=str(paths.top), exc_info=True)
                    else:
                        await on_lines([Message(Verbosity.ERROR, f'note: keeping build directory "{paths.tmp}"')])
                else:
                    try:
                        await paths.remove(helpers)
                    except OSError:
                        # Not raised: it would replace the build's own result. Nix drops it too (`~AutoDelete`,
                        # `file-system.cc:429`). The next build of the derivation deletes the old chroot first.
                        _log.warning("sandbox_not_removed", drv=str(drv_path), top=str(paths.top), exc_info=True)
            # NIX-DEFECT (#23): `cleanupBuild` (`derivation-builder.cc:1678`) deletes the scratch path of a valid
            # output only with `force`, which a build that succeeded passes, so a failed rebuild without the
            # sandbox leaves its scratch outputs in the store, unregistered, until a garbage collection. pynixd
            # could delete them on every path; it copies Nix, as the parity run compares the store directory.
            # Lillecarl/nix#401.
            if built:
                for path in redirected.values():
                    await anyio.to_thread.run_sync(delete_path, layout.real_path(path))
            await release_locks(locks, delete=built or settled)
            if user is not None:
                await anyio.to_thread.run_sync(user.release)
            times.cleanup_ms = ms_since(started)
            if ended is not None:
                # A result in flight holds this record, and the caller reads it after this block.
                times.total_ms = ms_since(ended)


def _write_external_job(
    paths: BuildPaths,
    drv: BasicDerivation,
    spec: ChildSpec,
    inputs: Iterable[StorePath],
    scratch: Mapping[str, StorePath],
    real_store_dir: Path,
    store_dir: str,
    user: build_users.BuildUser | None,
) -> Path:
    """``build.json`` (``external-derivation-builder.cc:37``), with its keys sorted and compact, as :func:`json.dump` writes.

    NIX-DEVIATION (#27): ``startChild`` gives the top directory to the build user
    (``chownToBuilder(topTmpDir)``, ``external-derivation-builder.cc:92``). pynixd
    keeps it, because the helper's job and its usage file are there, and the
    helper writes the usage file as root after the build. The build user gets
    ``build.json`` and the ``build`` directory. An external program that writes
    beside ``build.json`` fails; to reverse this, move the helper's files out of
    the top directory first. ``tests/root/test_external_builder_users.py`` holds
    both routes to the difference.
    """
    document = {
        "version": 1,
        "builder": drv.builder,
        "args": spec["args"],
        "env": spec["env"],
        "topTmpDir": str(paths.top),
        "tmpDir": str(paths.tmp),
        "tmpDirInSandbox": SANDBOX_BUILD_DIR,
        "storeDir": store_dir,
        "realStoreDir": str(real_store_dir),
        "system": drv.platform,
        "inputPaths": sorted(str(path) for path in inputs),
        "outputs": {name: str(path) for name, path in scratch.items()},
    }
    job = paths.top / "build.json"
    with open(os.open(job, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as out:
        out.write(json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False))
    build_users.chown_to(user, job)
    return job


async def _check_submitted(
    engine: StoreEngine,
    drv_path: StorePath,
    drv: BasicDerivation,
    submitted: Mapping[str, StorePath],
    start: int,
    stop: int,
    *,
    known: Mapping[str, StorePath] | None = None,
) -> LocalBuildResult:
    """``checkSubmittedOutputs`` (``derivation-builder-impl.cc:713``) up to the realisations, which the caller registers.

    The builder added each output already, so nothing moves and nothing is signed: a content-addressed output
    needs only its realisation signed. With *known*, the realised path of each output, the build is a check: it
    compares each submitted path with it and registers nothing.
    """
    infos: dict[str, ValidPathInfo] = {}
    for name, path in submitted.items():
        info = await engine.query_path_info(str(path))
        if info is None:
            return LocalBuildResult(
                BuildResultStatus.MISC_FAILURE, show_error(f"path '{magenta(path)}' is not valid"), start, stop
            )
        infos[name] = info
    failure = await check_outputs(
        drv_path,
        output_checks(drv.env),
        infos,
        store_dir=str(engine.layout.store_dir),
        path_info=lambda path: engine.query_path_info(str(path)),
        submitted=(drv_path.base_name().removesuffix(".drv"), drv.outputs),
    )
    if failure is not None:
        return LocalBuildResult(failure.status, failure.message, start, stop)
    for name in drv.outputs:
        if name not in submitted:
            return LocalBuildResult(
                BuildResultStatus.OUTPUT_REJECTED,
                f"builder for '{magenta(drv_path)}' failed to submit output path for '{magenta(name)}'",
                start,
                stop,
            )
    built = {name: infos[name] for name in drv.outputs}
    if known is not None:
        # NIX-DEFECT (#23): `checkSubmittedOutputs` (`derivation-builder-impl.cc:762`) has no check mode ("TODO:
        # handle --check"). It registers the submitted realisation, so a rebuild that differs fails with "Trying
        # to register a realisation ... but we already have another one locally" and status MiscFailure. pynixd
        # answers what a check of any other output answers, NotDeterministic. Lillecarl/nix#405.
        real_store_dir = engine.layout.real_store_dir
        for name, info in built.items():
            if info.path != known[name]:
                old, new = (magenta(f'"{real_store_dir / path.name}"') for path in (known[name], info.path))
                return LocalBuildResult(
                    BuildResultStatus.NOT_DETERMINISTIC,
                    f"derivation '{magenta(drv_path)}' may not be deterministic: output {old} differs from {new}",
                    start,
                    stop,
                )
        return LocalBuildResult(BuildResultStatus.BUILT, "", start, stop, paths=dict(known))
    return LocalBuildResult(
        BuildResultStatus.BUILT, "", start, stop, built, {name: info.path for name, info in built.items()}
    )


async def _compare(
    engine: StoreEngine,
    drv_path: StorePath,
    drv: BasicDerivation,
    collected: Collected,
    settings: BuildSettings,
    known: dict[str, StorePath],
    start: int,
    stop: int,
    *,
    user: build_users.BuildUser | None,
    tmp: Path,
    on_lines: Callable[[list[Output]], Awaitable[None]],
) -> LocalBuildResult:
    """The end of ``registerOutputs`` in check mode (``derivation-builder.cc:1546``, ``:1633``).

    A valid output the check verified becomes ``ultimate`` and is signed again, even when a later one differs.
    With ``keep-failed`` or a ``diff-hook``, a rebuilt output that differs moves from where the build made it to
    ``<path>.check``, and the hook compares the two as *user*, with the build directory *tmp* (``:1552``).
    """
    registered = {path: await engine.query_path_info(str(path)) for path in known.values()}
    failure, verified, kept = await anyio.to_thread.run_sync(
        lambda: compare_outputs(
            drv_path,
            collected.infos,
            registered,
            engine.layout.real_store_dir,
            known=known,
            rebuilt=collected.actual if settings.keep_failed or settings.diff_hook else None,
        )
    )
    if kept is not None and settings.diff_hook:
        await on_lines(await hooks.diff_hook(settings.diff_hook, user, *kept, drv_path, tmp))
    if verified:
        await anyio.to_thread.run_sync(_sign, verified, settings.secret_key_files)
        # The files of a valid output stay as they were.
        await engine.register_valid_paths(verified, synced=True)
    failure = (
        failure
        or collected.failure
        or await check_outputs(
            drv_path,
            output_checks(drv.env),
            collected.infos,
            store_dir=str(engine.layout.store_dir),
            path_info=lambda path: engine.query_path_info(str(path)),
        )
    )
    if failure is not None:
        return LocalBuildResult(failure.status, failure.message, start, stop)
    return LocalBuildResult(BuildResultStatus.BUILT, "", start, stop, paths=known)


@dataclass
class SetupMessages:
    """``processSandboxSetupMessages`` (``derivation-builder.cc:1029``) on the builder's terminal.

    Lines before one that starts with ``\\2`` are set-up messages, not log. A line that starts with ``\\1`` is a
    set-up error.

    NIX-DEVIATION (#27): after ``\\1``, ``processSandboxSetupMessages`` reads a
    serialised error (``readError``, ``derivation-builder.cc:1051``). pynixd takes
    the line's text instead: only Nix's own child writes that format, and an
    external program that prints ``\\1`` gets its own words back rather than a
    parse failure. Both fail the build with MiscFailure; only the message
    differs. Reverse it if an external builder emits Nix's error format.
    """

    pending: bytearray = field(default_factory=bytearray)
    messages: list[str] = field(default_factory=list)
    done: bool = False
    error: str | None = None

    def feed(self, piece: bytes) -> bytes:
        """The log in *piece*: what follows the ``\\2`` line."""
        if self.done:
            return piece
        self.pending += piece
        while not self.done and self.error is None and (end := self.pending.find(b"\n")) >= 0:
            line = bytes(self.pending[:end])
            del self.pending[: end + 1]
            if line.startswith(b"\x02"):
                self.done = True
            elif line.startswith(b"\x01"):
                self.error = (line[1:] + b"\n" + bytes(self.pending)).decode(errors="replace").strip()
            else:
                message = line.decode(errors="replace")
                _log.debug("sandbox_setup", message=message)
                self.messages.append(message)
        if not self.done:
            return b""
        rest = bytes(self.pending)
        self.pending.clear()
        return rest


class _Terminal:
    """The build's terminal, read until its last writer closes it or the helper ends.

    NIX-DEVIATION (#27): Nix reads until the last writer closes it (``ChildEOF``, ``derivation-building-goal.cc:1072``),
    so a process that left the builder's group holds the build for as long as it lives. The helper ends after the
    processes that it can end, unless it dies itself. pynixd then reads what the terminal holds. The cost: what a
    process that is left writes later is not in the log. To reverse this, drop :meth:`_watch_helper`.

    On darwin the log ends as in Nix: the helper there does not wait for the builder's group.
    """

    def __init__(self, master: int, process: HelperProcess) -> None:
        self._master = master
        self._process = process
        self._wait = anyio.CancelScope()
        self._helper_ended = False
        self._left = TERMINAL_BYTES

    @contextlib.asynccontextmanager
    async def watching(self) -> AsyncIterator[None]:
        """Watch the helper until it ends, which the body of this block sees to. An error of the body leaves as itself,
        not in a group."""
        error: Exception | None = None
        async with anyio.create_task_group() as tg:
            if not DARWIN:
                tg.start_soon(self._watch_helper)
            try:
                yield
            except Exception as e:  # raised below: the group would wrap it
                error = e
        if error is not None:
            raise error

    async def _watch_helper(self) -> None:
        # Shielded: a cancel that meets the helper's status makes anyio set the result of a cancelled future, and the loop
        # logs `InvalidStateError`. Measured at 6% of builds when the end of the log cancelled this.
        with anyio.CancelScope(shield=True):
            await self._process.wait()
        self._helper_ended = True
        self._wait.cancel()

    async def read(self, silence: float | None) -> bytes:
        """The next piece, or ``b""`` at the end. :exc:`TimeoutError` after *silence* seconds with nothing to read."""
        if not self._helper_ended:
            with anyio.move_on_after(silence) as self._wait:
                await anyio.wait_readable(self._master)
            if self._wait.cancelled_caught and not self._helper_ended:
                raise TimeoutError
        if self._helper_ended:
            # What the terminal holds, and no more: a process that is left may write without end.
            if self._left <= 0:
                return b""
            os.set_blocking(self._master, False)
        try:
            piece = os.read(self._master, 64 * 1024)
        except BlockingIOError:
            return b""
        except OSError as e:
            if e.errno != errno.EIO:
                raise
            return b""
        if self._helper_ended:
            self._left -= len(piece)
        return piece


async def _run(
    paths: BuildPaths,
    spec: ChildSpec,
    settings: BuildSettings,
    drv_path: StorePath,
    on_log: Callable[[bytes], Awaitable[None]],
    site: BuildSite,
    control: socket.socket | None = None,
    cgroup: Path | None = None,
    user: build_users.BuildUser | None = None,
    running: Callable[[int], contextlib.AbstractContextManager[None]] | None = None,
    *,
    handshake: bool = False,
    recursive: bool = False,
    helpers: Helpers | None = None,
) -> BuildFailure | BuilderFailed | None:
    """Run the helper on a pseudoterminal, as ``startBuild`` does, and wait under the two timeouts.

    *site* starts the helper and reads how it ended. *control* is the helper's end of the socket it binds added
    paths on; it closes here once the helper has it. *recursive*: the builder has the store's socket. *running*
    holds the helper's pid as an active build while it runs. With *handshake*, the builder itself ends its set-up
    on the terminal (:class:`SetupMessages`): an external builder does.
    """
    spec_file = paths.top / "spec.json"
    await anyio.to_thread.run_sync(_write_spec, spec_file, json.dumps(spec))
    master, slave = os.openpty()
    # `openSlave` (`derivation-builder.cc:980`): raw, so no `\n` becomes `\r\n` in the log.
    mode = termios.tcgetattr(slave)
    tty.cfmakeraw(mode)
    termios.tcsetattr(slave, termios.TCSANOW, mode)
    if user is not None:
        # `startBuild` (`derivation-builder.cc:491`).
        os.fchmod(slave, 0o600)
        os.fchown(slave, user.uid, 0)
    launch = await site.launch(paths, spec_file, cgroup, recursive=recursive)
    argv, fds = launch.argv, launch.fds
    if control is not None:
        argv.append(str(control.fileno()))
        fds.append(control.fileno())
    process: HelperProcess
    try:
        if helpers is not None and launch.forks:
            control_fd = None if control is None else control.fileno()
            process = await helpers.start(spec_file, slave, launch.status_write, control_fd)
        else:
            process = await anyio.open_process(
                argv, stdin=None, stdout=slave, stderr=slave, pass_fds=fds, cwd=launch.cwd
            )
    finally:
        os.close(slave)
        if launch.status_write >= 0:
            os.close(launch.status_write)
        if control is not None:
            control.close()
    tracked = contextlib.ExitStack()
    if running is not None:
        tracked.enter_context(running(process.pid))
    own_pids = bool(spec["chroot"] and spec["pid_namespace"])
    timed_out: str | None = None
    too_long = False
    log_size = 0
    setup = SetupMessages() if handshake else None
    log_ended = False
    terminal = _Terminal(master, process)
    async with terminal.watching():
        try:
            with anyio.move_on_after(settings.timeout or None) as overall:
                while True:
                    try:
                        piece = await terminal.read(settings.max_silent_time or None)
                    except TimeoutError:
                        timed_out = f"timed out after {settings.max_silent_time} seconds of silence"
                        break
                    if not piece:
                        log_ended = True
                        break
                    if setup is not None:
                        piece = setup.feed(piece)
                        if setup.error is not None:
                            break
                    if piece:
                        # Nix counts what the builder writes after the setup, and drops the chunk that passes the limit.
                        log_size += len(piece)
                        if settings.max_build_log_size and log_size > settings.max_build_log_size:
                            too_long = True
                            break
                        await on_log(piece)
            if overall.cancelled_caught:
                timed_out = f"timed out after {settings.timeout} seconds"
        finally:
            with anyio.CancelScope(shield=True):
                if not log_ended:
                    # A limit, a set-up error, or a cancelled build. Here on the host the helper ends the builder and what
                    # it left; elsewhere the builder dies with its helper.
                    if isinstance(site, HostSite):
                        with contextlib.suppress(ProcessLookupError):
                            process.send_signal(signal.SIGTERM)
                        with anyio.move_on_after(STOP_GRACE):
                            await process.wait()
                    if process.returncode is None:
                        with contextlib.suppress(ProcessLookupError):
                            process.kill()
                elif site.waits_for_exit:
                    # NIX-DEFECT (#23): `unprepareBuild` (`derivation-builder.cc:187`) kills the builder as its log
                    # ends, since a builder that closed its log may live on. A builder still on its way out then fails
                    # "due to signal 9": coreutils closes its output before it exits. pynixd waits `EXIT_GRACE` for
                    # the builder to exit, and only then has the helper kill it. Lillecarl/nix#428.
                    with anyio.move_on_after(EXIT_GRACE):
                        await process.wait()
                    if process.returncode is None:
                        with contextlib.suppress(ProcessLookupError):
                            process.send_signal(signal.SIGTERM)
                await process.wait()
                os.close(master)
                tracked.close()
                if user is not None and process.returncode != 0 and (spec["cgroup"] is not None or own_pids):
                    # The kernel ends them, with the sandbox's pid 1 or with the cgroup. The uid may be another pool's too.
                    if spec["cgroup"] is None:
                        await _await_gone(user.uid)
                elif user is not None and process.returncode != 0:
                    # `killChild` (`unix-derivation-builder.cc:126`): the helper may have died before it did this itself.
                    try:
                        await _end_processes(user, helpers)
                    except build_users.BuildUserError as e:
                        _log.warning("build_user_not_ended", drv=str(drv_path), uid=user.uid, error=str(e))
    # A site reads its status files to say how the set-up ended.
    setup_error = await anyio.to_thread.run_sync(site.setup_error, paths, launch)
    if timed_out is not None:
        return BuildFailure(BuildResultStatus.TIMED_OUT, f"building '{magenta(drv_path)}' {timed_out}")
    if too_long:
        # `doneFailureLogTooLong` (`derivation-building-goal.cc:1304`) names the goal, which prints no colour.
        return BuildFailure(
            BuildResultStatus.LOG_LIMIT_EXCEEDED,
            f"building derivation '{drv_path}' killed after writing more than "
            f"{settings.max_build_log_size} bytes of log output",
        )
    if setup is not None and setup.error is not None:
        setup_error = setup.error
    if setup_error:
        # `derivation-builder.cc:723` adds a trace, and the message is `Error::msg`, the error rendered with it.
        return BuildFailure(
            BuildResultStatus.MISC_FAILURE, show_error(setup_error, ("while setting up the build environment",))
        )
    if (
        process.returncode != 0
        and spec["cgroup"] is not None
        and (service := await anyio.to_thread.run_sync(build_cgroup.stopped_service)) is not None
    ):
        # Not the builder's own end, and no word of a signal: a kill reads as the OOM killer's, whose build waits for no
        # builder that may come. nixidae/nixidae#2361.
        return BuildFailure(
            BuildResultStatus.MISC_FAILURE,
            f"the service that holds the builds of this machine stopped, and '{magenta(drv_path)}' with it ('{service}')",
        )
    if setup is not None and not setup.done:
        ended = builder_ended(process.returncode)
        return BuildFailure(
            BuildResultStatus.MISC_FAILURE,
            f"while waiting for the build environment for '{magenta(drv_path)}' to initialize "
            f"({'succeeded' if ended is None else ended.reason}, previous messages: {'|'.join(setup.messages)})",
        )
    return await anyio.to_thread.run_sync(site.ended, paths, drv_path, process.returncode)


def _disk_full(*paths: Path) -> bool:
    return any(_free_bytes(path) < DISK_FULL_BYTES for path in paths)


def _free_bytes(path: Path) -> int:
    try:
        st = os.statvfs(path)
    except OSError:
        return DISK_FULL_BYTES
    return st.f_bavail * st.f_bsize


NO_PLUGIN_FROM_A_RULE: Final = (
    "this build does not run in pynixd's sandbox on the host, so a rule cannot give it the plugin"
)

NO_MEMORY_LIMIT: Final = "this machine cannot hold the build to its memory limit: it gets no cgroup of its own here"


def memory_limit_message(drv_path: StorePath, most_memory: int, cores: int) -> str:
    """:func:`what_ended <pynixd.limits.what_ended>` of pynixd reads it."""
    on = "1 core" if cores == 1 else f"{cores} cores"
    return (
        f"Cannot build '{magenta(drv_path)}'.\nReason: {ANSI_RED}ended by the memory limit of "
        f"{build_cgroup.size_words(most_memory)}, on {on}{ANSI_NORMAL}."
    )


def builder_failure_message(
    drv_path: StorePath,
    drv: BasicDerivation,
    reason: str,
    tail: list[str],
    settings: BuildSettings,
    *,
    disk_full: bool,
) -> str:
    """``fixupBuilderFailureErrorMessage`` (``derivation-building-goal.cc:1157``).

    The daemon's logger is never verbose, so the tail always shows.
    """
    msg = f"Cannot build '{magenta(drv_path)}'.\nReason: {ANSI_RED}builder {reason}{ANSI_NORMAL}."
    outputs = sorted(o.path for o in drv.outputs.values() if o.path)
    if outputs:
        msg += "\nOutput paths:" + "".join(f"\n  {magenta(path)}" for path in outputs)
    if tail:
        msg += f"\nLast {len(tail)} log lines:\n" + "".join(f"> {line}\n" for line in tail)
        command = "nix log" if settings.nix_command else "nix-store -l"
        msg += f"For full logs, run:\n  {ANSI_BOLD}{command} {drv_path}{ANSI_NORMAL}"
    if disk_full:
        msg += "\nnote: build failure may have been caused by lack of free disk space"
    return msg
