"""No collection takes what a build pod's template names. nixidae/nixidae#2514.

On a cluster, one `nix-store --gc` deleted the template's configuration file, and each build pod failed until central restarted.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.protocol import GCAction, Verbosity
from pynixd import Server
from pynixd.config import (
    BuildPodFarmSpec,
    BuildPodStoreSpec,
    KubernetesSettings,
    KubernetesTemplateSettings,
    ProvisioningSettings,
    ReverseAcceptorSettings,
    ScheduleMode,
)
from pynixd.provisioning import kubernetes
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store.collect import GCOptions, GCSettings, Spare
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pathlib import Path


class _NoCluster(kubernetes.KubernetesProvider):
    """A provider whose API server has no nodes and no pods."""

    async def watch_cluster(self) -> None:
        await anyio.sleep_forever()

    async def delete_left_build_pods(self, owner: object) -> list[str]:
        del owner
        return []


def _settings(named: str) -> ProvisioningSettings:
    pod = {
        "spec": {
            "containers": [{"name": "pynixd", "env": [{"name": "PYNIXD_CONFIG", "value": named}]}],
            "volumes": [{"name": "nix", "csi": {"driver": "nixkube"}}],
        }
    }
    return ProvisioningSettings(kubernetes=KubernetesSettings(templates={"pods": KubernetesTemplateSettings(pod=pod)}))


async def _collect(store: LocalEngineStore, spare: Spare, paths: frozenset[str] | None = None) -> None:
    async def report(_level: Verbosity, _text: str) -> None:
        pass

    action = GCAction.DELETE_DEAD if paths is None else GCAction.DELETE_SPECIFIC
    await store.engine.collect_garbage(
        GCOptions(action, paths=paths, spare=spare), settings=GCSettings(), report=report
    )


@pytest.mark.parametrize("spare", [Spare.SESSIONS, Spare.ASKED], ids=["of a client", "of pynixd"])
async def test_a_collection_keeps_what_a_template_names(
    spare: Spare, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "central"
    expression = 'let tool = builtins.toFile "tool" "t"; in builtins.toFile "pod.json" "runs ${tool}"'
    nix = [str(NIX_BIN), "eval", "--store", str(root), "--raw", "--expr"]
    _, named, _, _ = await run_subproc([*nix, expression])
    _, other, _, _ = await run_subproc([*nix, 'builtins.toFile "other" "o"'])
    monkeypatch.setattr(kubernetes, "KubernetesProvider", _NoCluster)
    store = LocalEngineStore(make_test_spec(store_id="local", store_path=root, no_probe=True, managed=True))
    # An answer holds its path for a time too. The test is for the hold that has no end.
    store.engine.asked.hold_seconds = 0
    pods = BuildPodStoreSpec(templates=["pods"], central_host="10.0.0.1", farm=BuildPodFarmSpec(volume="nix"))
    async with Server(
        stores={StoreId("local"): store, StoreId("pods"): pods.to_store("pods")},
        provisioning=_settings(named),
        unix_path=tmp_path / "s.sock",
        ssh_host="127.0.0.1",
        ssh_port=0,
        ssh_host_key=tmp_path / "ssh-key",
        reverse_acceptor=ReverseAcceptorSettings(
            enabled=True, host="127.0.0.1", port=0, host_key_path=tmp_path / "key", authorized_builder_keys=[]
        ),
        http_port=None,
        schedule_mode=ScheduleMode.proxy,
    ):
        before = {str(path) for path in await store.query_all_valid_paths()}
        assert named in before
        assert other in before
        await _collect(store, spare)
        left = {str(path)[44:] for path in await store.query_all_valid_paths()}
    assert left == {"pod.json", "tool"}
