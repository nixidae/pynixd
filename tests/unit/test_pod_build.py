"""A build pod's own pynixd (nixidae/nixidae#1560, spike): it builds what central planned, without probes."""

from __future__ import annotations

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd.build_job import Job, RunnerJob
from pynixd.config import LocalSocketStoreSpec, PynixdSettings
from pynixd.pod_build import planned, without_probe
from pynixd.provisioning.ticket import JoinTicket
from pynixd.store.no_daemon import NoDaemonStore
from pynixd_store.builder.settings import BuildSettings

_TICKET = JoinTicket(token="t", acceptor_host="central", acceptor_port=2235, controller_key="ssh-ed25519 AAAA")


def _settings() -> BuildSettings:
    return BuildSettings.from_nix_config(
        {"cores": {"value": "16"}, "experimental-features": {"value": ["configurable-impure-env"]}}, {"cores": "3"}
    )


def test_a_runner_pod_builds_with_what_central_planned_its_runner_with() -> None:
    """The runner's invocation came from central: the session's cores, or the pod's, would make another."""
    override = planned(Job(ticket=_TICKET, runner=RunnerJob(build_cores=5, impure_env={"A": "b"}), build_cores=9))
    assert override is not None
    built = override(_settings())
    assert (built.build_cores, dict(built.impure_env)) == (5, {"A": "b"})


def test_a_plain_pod_takes_central_s_cores_and_no_job_changes_nothing() -> None:
    override = planned(Job(ticket=_TICKET, build_cores=9))
    assert override is not None
    assert override(_settings()).build_cores == 9
    assert planned(Job(ticket=_TICKET)) is None


def test_the_pods_store_builds_no_probes() -> None:
    """A store with no daemon probes by default; the pod's store takes central's one build without probes."""
    spec = LocalSocketStoreSpec(store_id=LOCAL_STORE_ID, monitor=False, daemon=False, managed=True, pynixd_writes=True)
    assert NoDaemonStore(spec).probes_own_builder
    settings = PynixdSettings(stores={str(LOCAL_STORE_ID): spec})
    without_probe(settings)
    unprobed = settings.stores[str(LOCAL_STORE_ID)]
    assert isinstance(unprobed, LocalSocketStoreSpec)
    assert not NoDaemonStore(unprobed).probes_own_builder
