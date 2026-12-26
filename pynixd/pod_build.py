"""``pynixd build-pod``: a build pod's pynixd, a reverse builder for one build of central's. nixidae/nixidae#1560, spike.

Central's Secret gives the pod a job with a join ticket for this attempt
alone. The pod registers at central's reverse acceptor and serves central's
daemon sessions there, as any reverse builder: central sends the inputs, runs
``BuildDerivation`` with its log, and pulls the outputs. The pod ends when
central closes the connection (pynixd/docs/design/build-pod-isolation.md).
A ``recursive-nix`` build also gets an SSH key that central granted the
derivation, for its nested builds (``build_grant.py``).
"""

from __future__ import annotations

import argparse
import getpass
import os
import signal
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import structlog
import uvloop

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId

from . import _optional
from .build_job import JOB_NAME, KEY_NAME, Job
from .cli.base import load_settings, setup_logging
from .config import LocalSocketStoreSpec, ReverseInitiatorSettings, SSHSubprocessStoreSpec
from .instance import Server
from .recursive import RecursiveNix
from .service import Forward, Goals
from .store.daemon import DaemonStore

if TYPE_CHECKING:
    from collections.abc import Callable

    from pynixd_store.builder.settings import BuildSettings

    from .config import PynixdSettings
    from .context import PynixdContext
    from .store.abilities import BuildingStore
    from .store.sandbox_builder import SandboxBuilder

log = structlog.get_logger(__name__)

CENTRAL: Final = StoreId("central")
BUILD_USER: Final = "pynixd-build"
"""The local name of a build pod's uid that has none: central's SSH server reads the username ``pod``, not this."""


async def build_pod(job_dir: Path) -> int:
    """Serve central's one build of the job in *job_dir*; 0 once central closed the connection."""
    job = Job.model_validate_json(await anyio.Path(job_dir / JOB_NAME).read_text())
    settings = load_settings()
    without_probe(settings)
    settings.warm_start = False
    if job.nested is not None:
        settings.stores[str(CENTRAL)] = SSHSubprocessStoreSpec(
            host=job.nested.central_host,
            port=job.nested.central_port,
            username="pod",
            host_public_key=job.nested.central_host_key,
            client_keys=[str(job_dir / KEY_NAME)],
            no_schedule=True,
            monitor=False,
        )
    server = Server(stores=settings.to_stores(), settings=settings)
    async with server:
        scheduler = server.ctx.scheduler
        if scheduler is not None and scheduler.stores_opened is not None:
            await scheduler.stores_opened.wait()
        sandbox = server.ctx.stores[LOCAL_STORE_ID].sandbox_builder
        if sandbox is None:
            raise SystemExit("pynixd build-pod: the local store keeps no files here, so it has no sandbox")
        # A nested build goes to central, whose key refuses what the derivation does not build; none without it.
        recursive = None
        if job.nested is not None:
            central = server.ctx.stores[CENTRAL]
            if not isinstance(central, DaemonStore):
                raise SystemExit("pynixd build-pod: central is not a daemon store")
            recursive = nest(server.ctx, sandbox, central)
        arm(sandbox, job, recursive)
        # The ticket names the controller. The pod's own settings say how long a silent one keeps it.
        own = settings.reverse_initiator
        link = ReverseInitiatorSettings(
            max_jobs=1, keepalive_interval=own.keepalive_interval, keepalive_count_max=own.keepalive_count_max
        )
        initiator = _optional.reverse_client.ReverseInitiator(server.ctx, link, ticket=job.ticket)
        await initiator.serve_once()
        log.info("build_pod_released")
    return 0


def nest(ctx: PynixdContext, sandbox: SandboxBuilder, central: BuildingStore) -> RecursiveNix:
    """The pod's service forwards its builds to *central*, and a recursive-nix build's nested builds with them."""
    ctx.builds = Forward(sandbox.target, central, Goals(ctx))
    return RecursiveNix(ctx)


def arm(sandbox: SandboxBuilder, job: Job, recursive: RecursiveNix | None) -> None:
    """The pod's sandbox builds with what central planned, and serves a recursive-nix build with *recursive*."""
    sandbox.recursive = recursive
    sandbox.settings_override = planned(job)


def planned(job: Job) -> Callable[[BuildSettings], BuildSettings] | None:
    """What central planned the build with: the runner container's invocation holds the same
    (:func:`pynixd_store.builder.runner.planned_invocation`)."""
    if job.runner is not None:
        runner = job.runner
        return lambda settings: replace(settings, build_cores=runner.build_cores, impure_env=runner.impure_env)
    if job.build_cores is not None:
        cores = job.build_cores
        return lambda settings: replace(settings, build_cores=cores)
    return None


def without_probe(settings: PynixdSettings) -> None:
    """The pod's store builds the one derivation central placed here, so it proves nothing by probe builds.

    :meth:`SandboxBuilder.probe` builds a probe for each system of nix.conf: 1.59 s of the pod's 2.19 s server start (run
    ``nkunsb1``). It guards nothing here: a pod whose probe fails answers MISC_FAILURE, as a failed build does.
    """
    local = settings.stores.get(str(LOCAL_STORE_ID))
    if local is not None:
        settings.stores[str(LOCAL_STORE_ID)] = local.model_copy(update={"probe": False})


def _own_name() -> None:
    """asyncssh asks :func:`getpass.getuser` on each connection, which fails for a uid with no passwd entry and no USER.

    Measured in a nixkube farm pod as uid 1000: Python 3.14 raises :exc:`OSError` there, which asyncssh's
    :meth:`SSHClientConnectionOptions.prepare` does not catch, so the dial to central fails before it starts.
    """
    try:
        getpass.getuser()
    except (OSError, KeyError):
        os.environ["USER"] = BUILD_USER


def _own_home(settings: PynixdSettings) -> None:
    """Nix takes HOME only when this user owns it, and asks passwd else; a pod's image may have no entry for its uid.

    Measured in a farm pod as uid 1000 with no passwd: "cannot determine user's home directory". A ``HOME`` that
    is not there yet is made, so this user owns it. Else the home goes under the local store's root, which the
    pod writes: a build pod may have no writable ``/tmp`` (measured).
    """
    home = os.environ.get("HOME")
    if home and not os.path.lexists(home):
        Path(home).mkdir(parents=True)
    if home and Path(home).is_dir() and Path(home).stat().st_uid == os.geteuid():
        return
    local = settings.stores.get(str(LOCAL_STORE_ID))
    # A store at `/` is the machine's, whose root is no place for a home.
    if not isinstance(local, LocalSocketStoreSpec) or local.store_path == Path("/"):
        return
    own = Path(local.store_path) / "home"
    own.mkdir(exist_ok=True)
    os.environ["HOME"] = str(own)


async def until_terminated(job_dir: Path) -> int:
    """:func:`build_pod`, cancelled by SIGTERM. The container's pid 1 gets no default action for it (nixidae/nixidae#1830)."""
    code = 128 + signal.SIGTERM
    async with anyio.create_task_group() as tg:

        async def stop() -> None:
            with anyio.open_signal_receiver(signal.SIGTERM) as signals:
                async for _ in signals:
                    log.info("build_pod_terminated")
                    tg.cancel_scope.cancel()

        async def build() -> None:
            nonlocal code
            code = await build_pod(job_dir)
            tg.cancel_scope.cancel()

        tg.start_soon(stop)
        tg.start_soon(build)
    return code


def build_pod_main(args: argparse.Namespace) -> None:
    settings = load_settings()
    _own_name()
    _own_home(settings)
    setup_logging(settings)
    code = anyio.run(
        until_terminated,
        Path(args.job),
        backend="asyncio",
        backend_options={"loop_factory": uvloop.new_event_loop},
    )
    raise SystemExit(code)


def register(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    parser = sub.add_parser("build-pod", help="Serve one build for central, as a build pod (spike)")
    parser.add_argument("job", help="the directory of central's Secret: job.json, and key for a recursive-nix build")
    parser.set_defaults(func=build_pod_main)
