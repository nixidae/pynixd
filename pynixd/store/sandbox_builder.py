""":class:`SandboxBuilder`: pynixd's own sandbox, which builds into one local store (``docs/design/builder.md``).

A store whose files are on this machine (``LocalBuildStore``) holds one and hands it ``BuildDerivation`` (op 36)
when no scheduler runs. The scheduler calls :meth:`local_build_settings` and :meth:`build_here` itself, for its own log
fan-out. The builder holds the VMs, the recursive and action servers and the registration of realisations
(``docs/design/store-architecture.md``, step 7). :class:`PostBuildHook` runs Nix's post-build hook: every local store
has one, as a build on another store runs it too.
"""

from __future__ import annotations

import dataclasses
import time
from functools import partial
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import structlog

from nix_daemon_protocol.build_resources import BuildResources, ResourceSample
from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.opt_microseconds import OptMicroseconds
from nix_daemon_protocol.protocol import Verbosity
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.unkeyed_realisation import UnkeyedRealisation
from pynixd_store.builder import capabilities, hooks, local as local_builder
from pynixd_store.builder.cgroup import limits_memory, size_words
from pynixd_store.builder.darwin_vm import DarwinBuildVm
from pynixd_store.builder.env import read_builder_attrs
from pynixd_store.builder.plugin import IMPURE_CACHE_FEATURE, SHARED_TREE, Lasting, PluginContext, PluginError
from pynixd_store.builder.runner import RunnerSandbox
from pynixd_store.builder.settings import BuildSettings, NotBuiltHere, SandboxPath
from pynixd_store.builder.sibling import SiblingSandbox
from pynixd_store.builder.vm import BuildVm
from pynixd_store.drv_hash import basic_output_hashes
from pynixd_store.hintfmt import magenta, show_error
from pynixd_store.nix_config import nix_environment, read_nix_config_text, read_nix_version
from pynixd_store.signing import hash_keyed_realisation_fingerprint, read_secret_keys, realisation_fingerprint
from pynixd_store.temp_roots import ROOTS_CLOSE_SECONDS

from .. import store as store_package
from ..activity import BuildActivity, PostBuildHookActivity
from ..build_result import failure
from ..connection import KEPT_FROM_THE_DAEMON
from ..plugins import closed_buckets, derivation_plugins
from ..serde import BuildDerivationRequest, BuildDerivationResponse, BuildMode, BuildResult, BuildResultStatus, LogNext
from ..session import current
from ..system_features import UNKNOWN_PATH_KINDS, answers_for, terms_of
from ..terms import NO_TERMS, TERM_FEATURES
from ..unvouched import UnvouchedPaths, named_outputs
from .probe import ACCEPTED, NO_CHROOT_ENV, probe_request, refusal
from .sandbox_proof import Answer, Proof, SandboxProbes

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping, Set

    from nix_daemon_protocol.basic_derivation import BasicDerivation
    from nix_daemon_protocol.logs import LogMessage
    from pynixd_store.builder.restriction import ActionServer
    from pynixd_store.builder.spec import AwsCredentials
    from pynixd_store.builder.usage import BuildUsage

    from ..config import LocalSocketStoreSpec
    from ..housekeeping import Housekeeping
    from ..large_results import LargeResults
    from ..recursive import RecursiveNix
    from ..serde import SetOptionsRequest, StorePath
    from ..service import StoreService
    from .engine_store import EngineStore
    from .local_engine_store import LocalEngineStore

log = structlog.get_logger(__name__)

_PROBE_SECONDS = 60.0
"""A bound on one probe build, an ``echo`` with no inputs: past it start goes on, and the store probes again later."""

# `daemon.cc:271-283`: the daemon keeps its own value of these, even for a trusted client. pynixd's builder
# keeps the client's `store` and `builders` too, as the daemons do (`KEPT_FROM_THE_DAEMON`).
_NEVER_APPLIED = frozenset({"experimental-features", "plugin-files", "ssh-auth-sock"}) | KEPT_FROM_THE_DAEMON

ENFORCED_MAY_SET = frozenset(
    {
        "build-keep-log",
        "build-max-log-size",
        "build-timeout",
        "cores",
        "fallback",
        "keep-build-log",
        "keep-failed",
        "keep-going",
        "log-lines",
        "max-build-log-size",
        "max-jobs",
        "max-silent-time",
        "substitute",
        "timeout",
    }
)
"""What a client may set for a build under ``enforce_sandbox``. A list of what is open, so a new setting is closed.

A setting stays out when it moves the sandbox's wall (``sandbox-paths``) or when it names a program or a file that
pynixd uses outside it (``post-build-hook``, ``diff-hook``, ``netrc-file``, ``secret-key-files``)."""

_WARNED = frozenset(
    {
        "allow-new-privileges",
        "allowed-impure-host-deps",
        "build-dir",
        "diff-hook",
        "external-builders",
        "extra-impure-env",
        "extra-sandbox-paths",
        "filter-syscalls",
        "impure-env",
        "post-build-hook",
        "sandbox",
        "sandbox-build-dir",
        "sandbox-paths",
    }
)
"""The settings whose loss changes what a build sees or does, so the client hears of it. A client sends every setting
its nix.conf changes, and a warning for each would hide these."""


class SandboxBuilder:
    """pynixd's sandbox for *target*: what builds there, the build, and what Nix does after it."""

    def __init__(self, target: LocalEngineStore, spec: LocalSocketStoreSpec, hook: PostBuildHook) -> None:
        #: The store the sandbox builds into: its engine registers the outputs.
        self.target = target
        self.hook = hook
        self._nix_version_command = (spec.nix_bin, spec.environment)
        self._nix_version: str | None = None
        self._probes = SandboxProbes(str(target.store_id), self._send_probe)
        #: The builds that run here now, for whoever asked.
        self.running = 0
        #: Serves a recursive-nix build's builder over its job's service; the instance sets it at start, and without
        #: it the sandbox refuses those. It holds the instance's context, which each server's session needs.
        self.recursive: RecursiveNix | None = None
        self.large_results: LargeResults | None = None
        self.housekeeping: Housekeeping | None = None
        #: What a ``reapi`` build's builder talks to, when the instance serves the Remote Execution API.
        self.action_server: ActionServer | None = None
        #: Settings that win over the session's: a build pod builds with what central planned its runner with.
        self.settings_override: Callable[[BuildSettings], BuildSettings] | None = None
        #: The labels this machine registers with at a controller, which places builds here by them.
        self.registered_labels: frozenset[str] = frozenset()
        self.enforce_sandbox = spec.enforce_sandbox
        self.only_no_chroot = spec.only_no_chroot
        self.require_own_proc = spec.require_own_proc
        self.usage_sample_seconds = spec.usage_sample_seconds
        self.build_vm = (
            BuildVm.from_environment(
                memory_mib=spec.build_vm.memory_mib,
                cpus=spec.build_vm.cpus,
                dax_window_mib=spec.build_vm.dax_window_mib,
                disk_gib=spec.build_vm.disk_gib,
                network=spec.build_vm.network,
            )
            if spec.build_vm is not None
            else None
        )
        #: A Mac's two: the build VM is Linux's, and the darwin build VM darwin's.
        self.darwin_build_vm = (
            DarwinBuildVm.from_environment(spec.darwin_build_vm.snapshot) if spec.darwin_build_vm is not None else None
        )
        self.sibling_sandbox = SiblingSandbox(spec.sibling_sandbox) if spec.sibling_sandbox is not None else None
        runner = spec.runner_sandbox
        self.runner_sandbox = (
            RunnerSandbox(runner.top, runner.ready, runner.container, runner.root, runner.launch)
            if runner is not None
            else None
        )
        self._signs_each_path = spec.bucket is not None
        self.plugins = derivation_plugins(spec.derivation_plugins, PluginContext(target.engine.layout.state_dir))

    async def build_derivation(self, request: BuildDerivationRequest) -> BuildDerivationResponse | None:
        """pynixd's sandbox builds it (``docs/design/builder.md``), or refuses it.

        ``None`` when the sandbox builds nothing into this store: the route of op 36 is the daemon's. The daemon knows no
        terms (:mod:`pynixd.terms`), so a request with some never goes there.
        """
        client = current().client
        service = current().service
        options = client.options if client is not None else None
        session = await self.session_build_settings(request, options)
        terms = terms_of(request)
        if missing := terms.features - (frozenset[str]() if session is None else session.system_features):
            # Not `INPUT_REJECTED`, which is final: another store can have them.
            reason = f"a rule gives the build {terms.words()}, and this store lacks {', '.join(sorted(missing))}"
            return BuildDerivationResponse(result=failure(reason))
        if session is None:
            return None
        refusal = local_builder.rejection(request.drv_path, request.derivation, session)
        if refusal is not None:
            return input_rejected(refusal)
        settings = await self.local_build_settings(request, options)
        if isinstance(settings, NotBuiltHere):
            return input_rejected(settings.refusal(str(request.drv_path), self.target.store_id))

        async def send(message: LogMessage) -> None:
            if client is not None:
                await client.send(message)

        if not answers_for(request):
            await UnvouchedPaths(self.target).add_what_it_makes(request, self.target)
        verbosity = options.verbosity if options is not None else Verbosity.INFO
        resp = await self.build_here(request, settings, send, verbosity, service)
        if resp.result.status != BuildResultStatus.RAISED:
            return resp
        # `Store::buildDerivation` catches the `Error` and answers its rendered text (`entry-points.cc:89`).
        result = resp.result.model_copy(
            update={"status": BuildResultStatus.MISC_FAILURE, "error_msg": show_error(str(resp.result.error_msg))}
        )
        return resp.model_copy(update={"result": result})

    def _vm_for(
        self, drv: BasicDerivation, settings: BuildSettings
    ) -> BuildVm | DarwinBuildVm | SiblingSandbox | RunnerSandbox | None:
        """The VM a build of *drv* may run in: on a Mac, the Linux build VM for a Linux build, else the darwin one.
        A pod's runner or sandbox container takes the place of either."""
        if self.runner_sandbox is not None:
            return self.runner_sandbox
        if self.sibling_sandbox is not None:
            return self.sibling_sandbox
        if self.darwin_build_vm is None or local_builder.in_linux_guest(drv, settings, self.build_vm):
            return self.build_vm
        return self.darwin_build_vm

    async def local_build_settings(
        self, request: BuildDerivationRequest, options: SetOptionsRequest | None
    ) -> BuildSettings | NotBuiltHere:
        """The settings pynixd's sandbox builds *request* with, or why it does not build it.

        A repair of an output with no known path builds it, as ``checkPathValidity`` finds it absent.
        """
        settings = await self.session_build_settings(request, options)
        if settings is None:
            return NotBuiltHere("pynixd's builder does not build into this store")
        layout = self.target.engine.layout
        await read_builder_attrs(request.derivation.env)
        reason = (
            local_builder.unsupported(
                request.derivation,
                settings,
                store_dir=str(layout.store_dir),
                relocated=layout.store_dir != layout.real_store_dir,
                vm=self.build_vm,
            )
            or await self._realisations_unsupported(request)
            or await self._check_unsupported(request, settings)
            or self._recursive_unsupported(request)
            or self._plugin_unsupported(request)
        )
        if reason is None:
            return settings if self.settings_override is None else self.settings_override(settings)
        log.info("build_not_supported_here", drv=str(request.drv_path), reason=reason)
        return NotBuiltHere(reason)

    async def session_build_settings(
        self, request: BuildDerivationRequest, options: SetOptionsRequest | None
    ) -> BuildSettings | None:
        """The store's settings under the session's, or ``None`` when pynixd builds nothing here."""
        if not self.builds_here:
            return None
        # `builtin:fetchurl` sends `nixVersion` in its User-Agent.
        if request.derivation.builder == "builtin:fetchurl" and self._nix_version is None:
            nix_bin, extra_env = self._nix_version_command
            self._nix_version = await read_nix_version(nix_bin, nix_environment(self.target.engine.layout, extra_env))
        return self._with_own_settings(
            build_settings(
                await self.target.engine.nix_config(),
                options,
                enforce_sandbox=self.enforce_sandbox,
                nix_version=self._nix_version or "",
            )
        )

    @property
    def plugin_features(self) -> frozenset[str]:
        """The features this store's derivation plugins add: none where a pod's container is the sandbox."""
        if self.runner_sandbox is not None or self.sibling_sandbox is not None:
            return frozenset()
        return self.plugins.features

    @property
    def term_features(self) -> frozenset[str]:
        """The features of the terms that this sandbox can hold (:mod:`pynixd.terms`). A build in a VM or a pod's container
        has no cgroup of this machine that measures it, and no place for a plugin."""
        elsewhere = (self.runner_sandbox, self.sibling_sandbox, self.build_vm, self.darwin_build_vm)
        if any(site is not None for site in elsewhere):
            return frozenset()
        memory = {capabilities.MEMORY_LIMIT_FEATURE} if limits_memory() else set[str]()
        plugins = {capabilities.RULE_PLUGINS_FEATURE} if self.plugins.features else set[str]()
        trees = {capabilities.TREE_NAMES_FEATURE} if closed_buckets(self.plugins) else set[str]()
        return frozenset(memory | plugins | trees)

    def _with_own_settings(self, settings: BuildSettings) -> BuildSettings:
        """*settings* with what pynixd's own settings say: the features of the plugins, those of the terms and the
        registered labels, each granted as nix.conf grants one, ``only_no_chroot`` and ``require_own_proc``."""
        granted = self.plugin_features | self.term_features | self.registered_labels
        layout = self.target.engine.layout
        if settings.sandbox == "false" and layout.store_dir == layout.real_store_dir:
            # No build here has a place for a plugin. One that a derivation requires may do without the sandbox.
            granted -= {capabilities.RULE_PLUGINS_FEATURE, capabilities.TREE_NAMES_FEATURE}
        # Nix's settings cannot grant what this sandbox does not hold.
        declared = settings.system_features - TERM_FEATURES
        closed = closed_buckets(self.plugins)
        if (
            not granted
            and not closed
            and declared == settings.system_features
            and not self.require_own_proc
            and not self.only_no_chroot
        ):
            return settings
        return dataclasses.replace(
            settings,
            system_features=declared | granted,
            closed_buckets=closed,
            only_no_chroot=self.only_no_chroot,
            require_own_proc=self.require_own_proc,
        )

    async def with_own_terms(self, matrix: Mapping[str, Set[str]]) -> dict[str, set[str]]:
        """*matrix*, which the settings name, with the features of the terms that this sandbox holds, and no other of them."""
        settings = self._with_own_settings(
            build_settings(await self.target.engine.nix_config(), None, enforce_sandbox=self.enforce_sandbox)
        )
        terms = settings.system_features & TERM_FEATURES
        return {system: {*(features - TERM_FEATURES), *terms} for system, features in matrix.items()}

    def register_labels(self, features: Iterable[str]) -> None:
        """Accept the labels among *features*, which this machine registers with. A label says nothing of the sandbox;
        any other feature needs what the sandbox or Nix's settings give, so naming it does not grant it."""
        labels = {f for f in features if capabilities.kind_of(f) is capabilities.FeatureKind.LABEL} - TERM_FEATURES
        self.registered_labels |= labels

    def _plugin_unsupported(self, request: BuildDerivationRequest) -> str | None:
        """Why the plugins refuse *request* before it starts: it asks for two, one is off here, or a rule adds one where
        none can be added."""
        terms = terms_of(request)
        added = terms.plugins
        try:
            plugins = self.plugins.for_build(request.derivation, added)
        except PluginError as e:
            return str(e)
        if added:
            if capabilities.RULE_PLUGINS_FEATURE not in self.term_features or not self.plugins.features.issuperset(
                added
            ):
                return f"a rule gives the build {terms.words()}, and this store cannot do that"
            if terms.unsigned and self._signs_each_path:
                return (
                    "nobody may sign what a plugin of a rule made, and this store is in a bucket, which signs each path"
                )
            if terms.unsigned and any(o.kind in UNKNOWN_PATH_KINDS for o in request.derivation.outputs.values()):
                return "nobody may sign what a plugin of a rule made, and this needs outputs with paths known before the build"
        if terms.tree is not None and (
            capabilities.TREE_NAMES_FEATURE not in self.term_features
            or all(plugin.feature != IMPURE_CACHE_FEATURE for plugin in plugins)
        ):
            return f"a rule gives the build {terms.words()}, and this store cannot do that"
        off = next((plugin for plugin in plugins if plugin.feature not in self.plugin_features), None)
        return None if off is None else f"the plugin {off.name} builds nothing in a pod's container"

    async def external_builder_systems(self, options: SetOptionsRequest | None) -> frozenset[str]:
        """The systems the target's external builders take under the session's settings, the daemon's or pynixd's."""
        settings = build_settings(await self.target.engine.nix_config(), options, enforce_sandbox=self.enforce_sandbox)
        return frozenset().union(*(builder.systems for builder in settings.external_builders))

    async def closed_settings(self, options: SetOptionsRequest) -> list[str]:
        """The settings of *options* that ``enforce_sandbox`` keeps from a build here, and whose loss the client
        would notice: not one that repeats the store's own value."""
        if not self.enforce_sandbox:
            return []
        config = await self.target.engine.nix_config()
        return sorted(name for name in _WARNED & options.overrides.keys() if _differs(config, options, name))

    @property
    def builds_here(self) -> bool:
        """Whether this sandbox builds at all: the target is writable."""
        return self.target.engine.writable

    @property
    def sandbox(self) -> capabilities.Sandbox:
        """The shape of pynixd's sandbox here: a recursive builder needs the server the instance gives the builder."""
        return capabilities.Sandbox("pynixd's sandbox", builder_server=self.recursive is not None)

    def _recursive_unsupported(self, request: BuildDerivationRequest) -> str | None:
        """Why the sandbox's shape refuses *request*, or ``None``."""
        for feature in sorted(request.derivation.required_system_features):
            if (refused := capabilities.shape_refusal(feature, self.sandbox)) is not None:
                return refused
        return None

    async def _check_unsupported(self, request: BuildDerivationRequest, settings: BuildSettings) -> str | None:
        """Why the sandbox does not check *request*, or ``None``; also ``None`` for a request that does not check.

        ``DerivationGoal`` substitutes a missing output before it checks
        (``derivation-goal.cc:113``). pynixd's goals do that before they send a
        check; an output that is still not valid here has nothing to compare.
        """
        if request.build_mode != BuildMode.CHECK:
            return None
        paths = await self._known_paths(request)
        if paths is None:
            return "a check of an output with no path"
        if not all([await self.target.engine.is_valid_path_uncached(path) for path in paths]):
            return "a check of an output that is not valid"
        return None

    async def _known_paths(self, request: BuildDerivationRequest) -> list[str] | None:
        """Each output's path: the derivation's, else a floating output's realised one. ``None`` when one has none.

        An impure derivation has none to check or replace: it builds again (``derivation-goal.cc:71``).
        """
        if request.derivation.has_impure:
            return []
        paths: list[str] = []
        by_path, keys = await self._realisation_keys(request)
        for name, output in request.derivation.outputs.items():
            path = output.path
            if not path and await self._ca_derivations():
                found = await self.target.engine.query_realisation(keys[name], name, by_path=by_path)
                path = str(found[0]) if found is not None else ""
            if not path:
                return None
            paths.append(path)
        return paths

    async def _ca_derivations(self) -> bool:
        return "ca-derivations" in (await self.target.trust_policy()).experimental_features

    async def _realisations_unsupported(self, request: BuildDerivationRequest) -> str | None:
        """Why the sandbox does not build *request* for its realisations, or ``None``.

        Without ``ca-derivations`` Nix refuses a floating output when it
        reads the derivation, and without ``impure-derivations`` an impure one
        (``derivations.cc:325``).
        """
        kinds = {o.kind for o in request.derivation.outputs.values()}
        features = (await self.target.trust_policy()).experimental_features
        if OutputKind.IMPURE in kinds and "impure-derivations" not in features:
            return "an impure output without impure-derivations"
        if not await self._ca_derivations():
            return "a floating output without ca-derivations" if OutputKind.CA_FLOATING in kinds else None
        return None

    async def _realisation_keys(self, request: BuildDerivationRequest) -> tuple[bool, dict[str, str]]:
        """Whether this store keys a realisation by the derivation's path, and each output's key.

        Nix 2.34 keys it by ``staticOutputHashes`` of the derivation the daemon read (``derivation-building-goal.cc:307``
        of 2.34), which has no input derivation.
        """
        if FEATURE_REALISATION_WITH_PATH in self.target.features:
            return True, dict.fromkeys(request.derivation.outputs, request.drv_path.name)
        hashes = await basic_output_hashes(request.derivation)
        return False, {name: f"sha256:{digest}" for name, digest in hashes.items()}

    async def _realised(self, request: BuildDerivationRequest) -> dict[str, StorePath]:
        """``checkPathValidity`` (``derivation-building-goal.cc:1329``): the realised path of each output.

        A valid static output with no realisation gets one, as Nix registers it there. An impure
        derivation has none.
        """
        realised: dict[str, StorePath] = {}
        if request.derivation.has_impure or not await self._ca_derivations():
            return realised
        by_path, keys = await self._realisation_keys(request)
        engine = self.target.engine
        for name, output in request.derivation.outputs.items():
            found = await engine.query_realisation(keys[name], name, by_path=by_path)
            if found is not None:
                realised[name] = found[0]
            elif output.path and await engine.is_valid_path_uncached(output.path):
                await engine.register_drv_output(keys[name], name, output.path, (), by_path=by_path)
        return realised

    async def _register_realisations(
        self, request: BuildDerivationRequest, built: Iterable[tuple[str, StorePath]], settings: BuildSettings
    ) -> dict[str, set[Signature]]:
        """The end of ``registerOutputs`` (``derivation-builder.cc:1656``): sign and register each built output.

        Answers each output's signatures, which ``builtOutputs`` carries too.
        """
        by_path, drv_keys = await self._realisation_keys(request)
        fingerprint = realisation_fingerprint if by_path else hash_keyed_realisation_fingerprint
        keys = await anyio.to_thread.run_sync(read_secret_keys, settings.secret_key_files)
        signed: dict[str, set[Signature]] = {}
        for name, path in built:
            fp = fingerprint(drv_keys[name], name, path.name)
            sigs = signed[name] = {Signature(key.sign_fingerprint(fp)) for key in keys}
            await self.target.engine.register_drv_output(drv_keys[name], name, str(path), sigs, by_path=by_path)
        return signed

    async def build_here(
        self,
        request: BuildDerivationRequest,
        settings: BuildSettings,
        on_log: Callable[[LogMessage], Awaitable[None]],
        verbosity: int,
        service: StoreService | None,
    ) -> BuildDerivationResponse:
        """Build *request* in pynixd's sandbox and register its outputs in the target store.

        *on_log* gets Nix's ``actBuild`` activity (:class:`BuildActivity`). *verbosity*
        is the client's, which a builder's ``@nix`` message must pass. A recursive-nix build's nested builds go
        through *service*, the service of the build's job; a build no front asked for (``None``) serves the
        instance's.
        """
        drv_path = str(request.drv_path)
        recursive = None
        # What a recursive-nix builder adds. Closed after the registration and not at the builder's exit: an output
        # may refer to an added path.
        added = self.target.engine.temp_roots()
        if self.recursive is not None:
            recursive = self.recursive.server(
                service if service is not None else self.recursive.instance_service,
                self.target.engine,
                drv_path,
                added,
            )
        checking = request.build_mode == BuildMode.CHECK
        repairing = request.build_mode == BuildMode.REPAIR
        activity = BuildActivity(drv_path, on_log, verbosity, checking=checking, repairing=repairing)
        used: list[BuildUsage] = []
        signed: dict[str, set[Signature]] = {}
        killed: BuildUsage | None = None
        terms = terms_of(request)
        most_memory = terms.memory
        if terms != NO_TERMS:
            log.info("build_terms", drv=drv_path, terms=terms.words())
        if not answers_for(request):
            settings = dataclasses.replace(settings, secret_key_files=(), post_build_hook="")
        own_limit = False
        tree = terms.tree or SHARED_TREE
        await activity.start()
        self.running += 1
        if self.housekeeping is not None:
            self.housekeeping.build_began()
        try:
            while True:
                used.clear()
                async with Lasting() as lasting:
                    built = await local_builder.build(
                        self.target.engine,
                        request.drv_path,
                        request.derivation,
                        settings,
                        on_lines=activity.emit,
                        realised=partial(self._realised, request),
                        check=checking,
                        repair=repairing,
                        recursive=recursive,
                        actions=self.action_server,
                        vm=self._vm_for(request.derivation, settings),
                        on_usage=used.append,
                        sample_seconds=self.usage_sample_seconds,
                        aws_credentials=_aws_credentials,
                        helpers=self.target.daemon_client.helpers,
                        plugins=self.plugins.for_build(request.derivation, terms.plugins),
                        plugins_by_rule=terms.plugins,
                        lasting=lasting,
                        tree=tree,
                        most_memory=most_memory,
                    )
                    if (
                        built.status is BuildResultStatus.BUILT
                        and not request.derivation.has_impure
                        and await self._ca_derivations()
                    ):
                        signed = await self._register_realisations(
                            request, ((name, info.path) for name, info in built.outputs.items()), settings
                        )
                    lasting.passed = built.status is BuildResultStatus.BUILT
                    lasting.failed = bool(used) and not lasting.passed
                own_limit = most_memory is not None and bool(used) and used[-1].own_limit_hits > 0
                # Under a floor the builds share one limit: again at once beside the others, it would meet the same.
                shared = self.target.daemon_client.memory_floor is not None and self.running > 1 and not own_limit
                if shared or (cores := fewer_cores_here(built.status, used, settings.build_cores)) is None:
                    break
                killed = used[-1]
                log.warning("build_out_of_memory", drv=drv_path, cores=settings.build_cores, retry_cores=cores)
                await on_log(
                    LogNext(
                        text=f"pynixd: {ender(most_memory if own_limit else None)} ended the build of '{drv_path}' on "
                        f"{settings.build_cores} cores; building it again with {cores}\n"
                    )
                )
                settings = dataclasses.replace(settings, build_cores=cores)
                # It started from nothing once, and goes on with what it made.
                tree = dataclasses.replace(tree, empty=False)
            if self.target.daemon_client.memory_floor is not None and not own_limit:
                built = out_of_room(built, used)
            # Inside `actBuild`, which the goal keeps until it ends (`derivation-building-goal.cc:1079`).
            if (
                settings.post_build_hook
                and built.status is BuildResultStatus.BUILT
                and (vouched := await self._vouched(built))
            ):
                failure = await self.hook.run(settings, request.drv_path, vouched, on_log)
                if failure is not None:
                    built = dataclasses.replace(built, status=BuildResultStatus.MISC_FAILURE, error_msg=failure)
            read: set[StorePath] = set()
            if built.status is BuildResultStatus.ALREADY_VALID:
                read = named_outputs(request)
            elif request.build_mode == BuildMode.NORMAL:
                read = set(request.derivation.input_srcs)
            if (
                self.large_results is not None
                and built.status is BuildResultStatus.BUILT
                and request.build_mode == BuildMode.NORMAL
                and answers_for(request)
                # The question for a result needs the path of each output.
                and all(request.derivation.output_paths().values())
            ):

                async def say(text: str) -> None:
                    await on_log(LogNext(text=text))

                outputs = set(built.paths.values())
                # The inputs of a fetch are its tools: the build that waits for the source would wait for them too.
                fetches = all(output.is_fixed_ca for output in request.derivation.outputs.values())
                inputs: set[StorePath] = set() if fetches else set(request.derivation.input_srcs)
                if self.housekeeping is not None and self.housekeeping.takes_notes:
                    await self.housekeeping.note(outputs, inputs, read)
                else:
                    await self.large_results.publish(outputs, say)
                    if inputs:
                        await self.large_results.publish_inputs(inputs, say)
            elif self.housekeeping is not None and read:
                await self.housekeeping.note(set(), set(), read)
        finally:
            self.running -= 1
            if self.housekeeping is not None:
                self.housekeeping.build_ended()
            with anyio.CancelScope(shield=True):
                try:
                    await activity.stop()
                finally:
                    with anyio.move_on_after(ROOTS_CLOSE_SECONDS):
                        await added.close()
        # `--print-out-paths` prints these; `GoalEngine` keys them by `DrvOutput`, and copies the signatures.
        # `BuildResult.for_the_wire` fills the shape the client reads from the one this store's Nix writes.
        by_path, keys = await self._realisation_keys(request)
        by_name: dict[str, UnkeyedRealisation] | None = None
        by_id: dict[str, Realisation] | None = None
        if by_path:
            by_name = {
                name: UnkeyedRealisation(out_path=path, signatures=signed.get(name, set()))
                for name, path in built.paths.items()
            }
        else:
            by_id = {
                f"{keys[name]}!{name}": Realisation(
                    id=DrvOutput(drv_hash=keys[name], output_name=name),
                    out_path=path,
                    signatures=sorted(signed.get(name, set()), key=lambda s: (s.name, s.signature)),
                )
                for name, path in built.paths.items()
            }
        resources = _resources(used[0], killed) if used else BuildResources()
        if built.output_times is not None:
            resources.output_times = built.output_times
        return BuildDerivationResponse(
            result=BuildResult(
                status=int(BuildResultStatus.RAISED if built.raised else built.status),
                error_msg=built.error_msg,
                times_built=1 if built.status is BuildResultStatus.BUILT else 0,
                is_non_deterministic=int(built.status is BuildResultStatus.NOT_DETERMINISTIC),
                start_time=built.start_time,
                stop_time=built.stop_time,
                built_outputs=by_id,
                built_outputs_by_name=by_name,
                # NIX-DEVIATION (#27): `linux-derivation-builder.cc:950` fills `cpuUser` and `cpuSystem`
                # from the build's cgroup alone, so without `use-cgroups` Nix sends neither. pynixd sends
                # the helper's `wait4` usage too: the scheduler's observations read it (nixidae/nixidae#1187).
                # To reverse it, show a client that misreads a BuildResult with CPU times.
                cpu_user=OptMicroseconds(tag=1, value=used[0].cpu_user_us) if used else OptMicroseconds(),
                cpu_system=OptMicroseconds(tag=1, value=used[0].cpu_system_us) if used else OptMicroseconds(),
                resources=resources,
            )
        )

    async def _vouched(self, built: local_builder.LocalBuildResult) -> list[StorePath]:
        """The outputs for which pynixd answers: those that *built* made now, and those that were there and are not
        :data:`~pynixd_store.held_by_tables.UNVOUCHED`."""
        made = {info.path for info in built.outputs.values()}
        there = set(built.paths.values()) - made
        unvouched = await UnvouchedPaths(self.target).among(there)
        return [path for path in built.paths.values() if path not in unvouched]

    async def probe(self) -> Proof:
        """What this sandbox builds into its target: nix.conf's systems and features, proven by builds.

        Systems that build in the same way share one probe, and so do they for each of :data:`BUILT_FEATURES`
        (:class:`SandboxProbes`). The other features go with each system that built. A second call builds only the
        probes that did not end in time.

        Before the server serves: a store that has not proved a system builds
        nothing, and placement fails a build for which no store is left
        (:meth:`Placer._fail_no_compatible_store`). sg1's pynixd-0 took every build
        and failed each in 0.33 s, as its sandbox could not mount ``/proc``.
        """
        settings = self._with_own_settings(
            build_settings(await self.target.engine.nix_config(), None, enforce_sandbox=self.enforce_sandbox)
        )
        systems = {settings.system, *settings.extra_platforms}
        features = capabilities.offered(settings, self.sandbox)
        built = {feature for feature in features if capabilities.kind_of(feature) is capabilities.FeatureKind.BUILT}
        labels = set(features - built)
        store_id = str(self.target.store_id)
        log.info("store_probing", store_id=store_id, systems=sorted(systems), features=sorted(features))
        started = time.monotonic()
        proof = await self._probes.run(settings, built)
        proof = Proof({system: features | labels for system, features in proof.matrix.items()}, proof.complete)
        log.info(
            "store_probed",
            store_id=store_id,
            feature_matrix={k: sorted(v) for k, v in proof.matrix.items()},
            complete=proof.complete,
            seconds=round(time.monotonic() - started, 2),
        )
        return proof

    async def _send_probe(
        self,
        name: str,
        system: str,
        required_features: str,
        args: list[str],
        extra_env: dict[str, str] | None = None,
    ) -> Answer | None:
        """Build one probe in pynixd's sandbox. ``None`` when it did not end in time: a busy machine is not a "no"."""
        if self.only_no_chroot:
            extra_env = NO_CHROOT_ENV | (extra_env or {})
        request = probe_request(name, system, required_features, args, extra_env)
        messages: list[LogMessage] = []

        async def keep(message: LogMessage) -> None:
            messages.append(message)

        try:
            with anyio.fail_after(_PROBE_SECONDS):
                session = await self.session_build_settings(request, None)
                if session is None:
                    return name, False, "pynixd's builder does not build into this store"
                rejected = local_builder.rejection(request.drv_path, request.derivation, session)
                if rejected is not None:
                    return name, False, rejected
                settings = await self.local_build_settings(request, None)
                if isinstance(settings, NotBuiltHere):
                    return name, False, settings.reason
                # The machine's hook is for what a client builds; one that fails would fail every probe.
                settings = dataclasses.replace(settings, post_build_hook="")
                roots = self.target.engine.temp_roots()
                try:
                    for path in request.derivation.output_paths().values():
                        await roots.add(path)
                    resp = await self.build_here(request, settings, keep, Verbosity.INFO, None)
                finally:
                    with anyio.CancelScope(shield=True), anyio.move_on_after(_PROBE_SECONDS):
                        await roots.close()
        except TimeoutError:
            log.warning("probe_timed_out", store_id=str(self.target.store_id), probe=name, seconds=_PROBE_SECONDS)
            return None
        except Exception as e:
            # A probe answers whether the sandbox builds; a raise here is a no, not a failed start.
            log.warning("probe_crashed", store_id=str(self.target.store_id), probe=name, exc_info=True)
            return name, False, f"{type(e).__name__}: {e}"
        if resp.result.status in ACCEPTED:
            return name, True, ""
        return name, False, refusal(resp.result.error_msg, resp.result.status, messages)


class PostBuildHook:
    """Nix's post-build hook for one local store, *target*: after a build here, and after one on another store."""

    def __init__(self, target: EngineStore, spec: LocalSocketStoreSpec) -> None:
        self.target = target
        self._nix_command = (spec.nix_bin, spec.environment)
        self._enforce_sandbox = spec.enforce_sandbox

    async def after(
        self,
        request: BuildDerivationRequest,
        options: SetOptionsRequest | None,
        out_paths: Iterable[StorePath],
        on_log: Callable[[LogMessage], Awaitable[None]],
    ) -> str | None:
        """``runPostBuildHook`` here after a build on another store (``derivation-building-goal.cc:765``): its failure.

        The daemon of the target store never sees that build, so pynixd runs the hook whatever the route.
        """
        settings = await self._settings(options)
        if not settings.post_build_hook:
            return None
        return await self.run(settings, request.drv_path, out_paths, on_log)

    async def configured(self, options: SetOptionsRequest | None) -> bool:
        """Whether :meth:`after` runs a hook for a client with *options*."""
        return bool((await self._settings(options)).post_build_hook)

    async def _settings(self, options: SetOptionsRequest | None) -> BuildSettings:
        return build_settings(await self.target.engine.nix_config(), options, enforce_sandbox=self._enforce_sandbox)

    async def run(
        self,
        settings: BuildSettings,
        drv_path: StorePath,
        out_paths: Iterable[StorePath],
        on_log: Callable[[LogMessage], Awaitable[None]],
    ) -> str | None:
        """``runPostBuildHook`` (``derivation-building-goal.cc:148``) after a build or a check (``:1145``): its failure.

        The hook gets the daemon's environment, and ``NIX_CONFIG`` holds every setting as the session set them.
        """
        nix_bin, extra_env = self._nix_command
        env = nix_environment(self.target.engine.layout, extra_env)
        config = await read_nix_config_text(
            nix_bin, env, self.target.daemon_client.config_arguments(), settings.session
        )
        activity = PostBuildHookActivity(settings.post_build_hook, str(drv_path), on_log)
        await activity.start()
        try:
            code = await hooks.post_build_hook(
                settings.post_build_hook, env, drv_path, out_paths, config, on_line=activity.line
            )
        finally:
            with anyio.CancelScope(shield=True):
                await activity.stop()
        if code == 0:
            return None
        return show_error(f'program "{magenta(settings.post_build_hook)}" {magenta(hooks.status_text(code))}')


def ender(own_limit: int | None) -> str:
    return "the OOM killer" if own_limit is None else f"its memory limit of {size_words(own_limit)}"


def fewer_cores_here(status: BuildResultStatus, used: list[BuildUsage], cores: int) -> int | None:
    """Half of *cores*, after the build's cgroup counted an OOM kill and its builder failed; else ``None``.

    Not after a timeout or a refusal: a build that also met the OOM killer would time out again, once per halving.

    ``NIX_BUILD_CORES`` is not part of the derivation's hash, so the next attempt builds the same outputs, and here,
    with its inputs in place already. A build on one core fails as it stands (nixidae/nixidae#1558).
    """
    if status not in (BuildResultStatus.PERMANENT_FAILURE, BuildResultStatus.TRANSIENT_FAILURE) or cores <= 1:
        return None
    return cores // 2 if used and used[-1].oom_kills > 0 else None


def out_of_room(built: local_builder.LocalBuildResult, used: list[BuildUsage]) -> local_builder.LocalBuildResult:
    """*built*, as a fault of the machine when the memory floor ended the last attempt: another store may have room.

    Without a floor the kernel takes a build when the machine has nothing left, and the failure stays the build's.
    """
    if built.status is BuildResultStatus.PERMANENT_FAILURE and used and used[-1].oom_kills > 0:
        return dataclasses.replace(built, status=BuildResultStatus.TRANSIENT_FAILURE)
    return built


def _resources(usage: BuildUsage, killed: BuildUsage | None) -> BuildResources:
    return BuildResources(
        measured=1,
        source=usage.source,
        cpu_user_us=usage.cpu_user_us,
        cpu_system_us=usage.cpu_system_us,
        peak_memory_bytes=usage.peak_memory_bytes,
        io_read_bytes=usage.io_read_bytes,
        io_write_bytes=usage.io_write_bytes,
        cpu_stall=_stall(usage.cpu_stall_us),
        memory_stall=_stall(usage.memory_stall_us),
        io_stall=_stall(usage.io_stall_us),
        samples=[ResourceSample(**dataclasses.asdict(sample)) for sample in usage.samples],
        host_source=usage.host_source or "",
        host_cpu_user_us=usage.host_cpu_user_us or 0,
        host_cpu_system_us=usage.host_cpu_system_us or 0,
        host_peak_memory_bytes=usage.host_peak_memory_bytes or 0,
        cores=usage.cores,
        oom_kills=usage.oom_kills,
        killed_cores=killed.cores if killed else 0,
        killed_peak_bytes=(killed.host_peak_memory_bytes or killed.peak_memory_bytes) if killed else 0,
    )


def _stall(us: int | None) -> OptMicroseconds:
    return OptMicroseconds() if us is None else OptMicroseconds(tag=1, value=us)


def _aws_credentials(profile: str | None) -> AwsCredentials | None:
    """botocore takes ~90 ms to import, so :mod:`s3_binary_cache` loads with the first ``s3://`` fetch, not at start."""
    return store_package.resolve_aws_credentials(profile)


def build_settings(
    config: Mapping[str, Any], options: SetOptionsRequest | None, *, enforce_sandbox: bool, nix_version: str = ""
) -> BuildSettings:
    """The store's *config* under the session's *options*: every one, or :data:`ENFORCED_MAY_SET` alone."""
    overrides = build_overrides(options)
    if enforce_sandbox:
        overrides = {name: value for name, value in overrides.items() if name in ENFORCED_MAY_SET}
    return BuildSettings.from_nix_config(config, overrides, nix_version=nix_version, enforce_sandbox=enforce_sandbox)


def _differs(config: Mapping[str, Any], options: SetOptionsRequest, name: str) -> bool:
    """Whether the session's value of *name* is another one than the store's own.

    An ``extra-`` name adds, so any value does. Nix prints ``sandbox-paths`` as a map and a client sends words.
    """
    asked = options.overrides[name].split()
    entry = config.get(name)
    own = entry["value"] if entry is not None else None
    if name == "sandbox-paths":
        return set(SandboxPath.parse_all(asked)) != set(SandboxPath.parse_all(own))
    if isinstance(own, bool):
        return asked != [str(own).lower()]
    if isinstance(own, list):
        return asked != [str(word) for word in own]
    return asked != (own.split() if isinstance(own, str) else [])


def build_overrides(options: SetOptionsRequest | None) -> dict[str, str]:
    """The session's settings for a build: ``ClientSettings::apply`` (``daemon.cc:234``).

    The fixed fields of SetOptions apply first and the overrides over them.
    ``build-timeout`` is the old name of ``timeout``.
    """
    if options is None:
        return {}
    overrides = {
        "keep-failed": "true" if options.keep_failed else "false",
        "keep-going": "true" if options.keep_going else "false",
        "fallback": "true" if options.try_fallback else "false",
        "max-jobs": str(options.max_build_jobs),
        "max-silent-time": str(int(options.max_silent_time)),
        "cores": str(options.build_cores),
        "substitute": "true" if options.use_substitutes else "false",
    }
    # `ClientSettings::overrides` is a `std::map`: `apply` walks it sorted.
    overrides.update((k, v) for k, v in sorted(options.overrides.items()) if k not in _NEVER_APPLIED)
    if "build-timeout" in overrides:
        overrides.setdefault("timeout", overrides["build-timeout"])
    return overrides


def input_rejected(reason: str) -> BuildDerivationResponse:
    return BuildDerivationResponse(
        result=BuildResult(
            status=int(BuildResultStatus.INPUT_REJECTED),
            error_msg=reason,
            times_built=0,
            is_non_deterministic=0,
            start_time=0,
            stop_time=0,
            built_outputs={},
            built_outputs_by_name={},
        )
    )
