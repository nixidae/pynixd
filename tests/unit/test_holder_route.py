"""The holder's EndpointSlices and Lease mirror (`pynixd/holder_route.py`, docs/design/kubernetes-ha-routing.md).

An in-memory API server stands in for Kubernetes: it keeps a ``resourceVersion`` per object and refuses an update
that names an old one, as the API server does. Each refusal test also shows the write that passes where it may.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any

import anyio
import pytest
from pydantic import ValidationError

from pynixd.config import KubernetesRouteSpec, PynixdSettings
from pynixd.holder_route import (
    LEASES,
    SLICES,
    HolderRoute,
    Pod,
    RouteError,
    differs,
    endpoint_slice,
    slice_name,
)

POD = Pod("pynixd-0", "10.0.0.10", "nixkube")
OTHER = Pod("pynixd-1", "10.0.0.11", "nixkube")
SPEC = KubernetesRouteSpec(services=["pynixd", "pynixd-lb"], ports={"ssh": 22})

type Manifest = dict[str, Any]


@dataclass
class FakeLease:
    epoch: int | None = 7
    timing: Any = field(default_factory=lambda: type("T", (), {"ttl": 15.0})())
    renewals: anyio.Event | None = None

    async def renewed(self) -> None:
        if self.renewals is None:
            self.renewals = anyio.Event()
        await self.renewals.wait()

    def renew(self) -> None:
        if self.renewals is not None:
            self.renewals.set()
            self.renewals = None


@dataclass
class FakeApi:
    """Objects by ``(version, kind, name)``; each write bumps the ``resourceVersion``."""

    objects: dict[tuple[str, str, str], Manifest] = field(default_factory=dict)
    writes: list[tuple[str, str]] = field(default_factory=list)
    version: int = 0
    race: bool = False
    """The next GET answers, then another writer changes the object: the next update names a stale version."""
    failures: int = 0

    def put(self, version: str, kind: str, body: Manifest) -> None:
        self.version += 1
        stored = copy.deepcopy(body)
        stored["metadata"]["resourceVersion"] = str(self.version)
        self.objects[version, kind, body["metadata"]["name"]] = stored

    async def call(self, method: str, version: str, url: str, body: Manifest | None) -> tuple[int, Manifest]:
        if self.failures:
            self.failures -= 1
            raise RouteError("the API server does not answer")
        kind, _, name = url.partition("/")
        key = (version, kind, name or (body or {}).get("metadata", {}).get("name", ""))
        live = self.objects.get(key)
        if method == "GET":
            if live is None:
                return HTTPStatus.NOT_FOUND, {}
            answer = copy.deepcopy(live)
            if self.race:
                self.race = False
                self.put(version, kind, live)
            return HTTPStatus.OK, answer
        if body is None:
            raise AssertionError(f"{method} without a body")
        if method == "POST":
            if live is not None:
                return HTTPStatus.CONFLICT, {}
        elif live is None or body["metadata"].get("resourceVersion") != live["metadata"]["resourceVersion"]:
            return HTTPStatus.CONFLICT, {}
        self.writes.append((method, key[2]))
        self.put(version, kind, body)
        return HTTPStatus.CREATED, self.objects[key]

    def slice(self, service: str) -> Manifest:
        return self.objects[SLICES, "endpointslices", slice_name(service)]


class FakeRoute(HolderRoute):
    def __init__(self, lease: FakeLease, api: FakeApi, pod: Pod = POD) -> None:
        super().__init__(SPEC, lease, pod)  # type: ignore[arg-type]  # a stand-in with what the route reads
        self.api = api

    async def _call(self, method: str, version: str, url: str, body: Manifest | None = None) -> tuple[int, Manifest]:
        return await self.api.call(method, version, url, body)


def _ready(live: Manifest) -> list[tuple[str, bool]]:
    return [(endpoint["addresses"][0], endpoint["conditions"]["ready"]) for endpoint in live["endpoints"]]


async def test_the_holder_writes_a_slice_per_service_and_the_lease_mirror() -> None:
    api = FakeApi()
    await FakeRoute(FakeLease(), api).assert_route()
    for service in SPEC.services:
        live = api.slice(service)
        assert _ready(live) == [(POD.ip, True)]
        assert live["metadata"]["labels"]["kubernetes.io/service-name"] == service
        assert live["ports"] == [{"name": "ssh", "port": 22, "protocol": "TCP"}]
    mirror = api.objects[LEASES, "leases", "pynixd"]["spec"]
    assert (mirror["holderIdentity"], mirror["leaseTransitions"], mirror["leaseDurationSeconds"]) == ("pynixd-0", 7, 15)


async def test_an_unchanged_slice_is_not_written_again_and_the_mirror_is() -> None:
    api = FakeApi()
    route = FakeRoute(FakeLease(), api)
    await route.assert_route()
    api.writes.clear()
    await route.assert_route()
    assert api.writes == [("PUT", "pynixd")]


async def test_the_new_holder_replaces_the_old_holder_s_slice() -> None:
    api = FakeApi()
    await FakeRoute(FakeLease(epoch=6), api, OTHER).assert_route()
    assert _ready(api.slice("pynixd")) == [(OTHER.ip, True)]
    await FakeRoute(FakeLease(epoch=7), api).assert_route()
    assert _ready(api.slice("pynixd")) == [(POD.ip, True)]
    assert api.objects[LEASES, "leases", "pynixd"]["spec"]["leaseTransitions"] == 7


async def test_an_instance_past_its_deadline_writes_nothing() -> None:
    api = FakeApi()
    await FakeRoute(FakeLease(epoch=None), api).assert_route()
    assert api.writes == []
    await FakeRoute(FakeLease(epoch=7), api).assert_route()
    assert api.writes != []


async def test_an_update_after_another_write_is_refused() -> None:
    """A thawed old holder read the slice, the new holder wrote it, the old holder's update names the old version."""
    api = FakeApi()
    await FakeRoute(FakeLease(epoch=8), api, OTHER).assert_route()
    api.race = True
    await FakeRoute(FakeLease(epoch=7), api).assert_route()
    assert _ready(api.slice("pynixd")) == [(OTHER.ip, True)]
    # The control: the next round, with no write between read and update, lands.
    await FakeRoute(FakeLease(epoch=7), api).assert_route()
    assert _ready(api.slice("pynixd")) == [(POD.ip, True)]


async def test_a_withdraw_marks_this_pod_not_ready() -> None:
    api = FakeApi()
    route = FakeRoute(FakeLease(), api)
    await route.assert_route()
    await route.withdraw()
    assert _ready(api.slice("pynixd")) == [(POD.ip, False)]
    assert _ready(api.slice("pynixd-lb")) == [(POD.ip, False)]


async def test_a_withdraw_leaves_the_next_holder_s_slice_alone() -> None:
    api = FakeApi()
    await FakeRoute(FakeLease(), api).assert_route()
    await FakeRoute(FakeLease(epoch=8), api, OTHER).assert_route()
    await FakeRoute(FakeLease(), api).withdraw()
    assert _ready(api.slice("pynixd")) == [(OTHER.ip, True)]


async def test_a_withdraw_after_a_lost_lease_writes_nothing() -> None:
    api = FakeApi()
    lease = FakeLease()
    route = FakeRoute(lease, api)
    await route.assert_route()
    lease.epoch = None
    await route.withdraw()
    assert _ready(api.slice("pynixd")) == [(POD.ip, True)]


async def test_a_failed_round_is_tried_again_at_the_next_renew() -> None:
    api = FakeApi(failures=1)
    lease = FakeLease()
    async with anyio.create_task_group() as group:
        group.start_soon(FakeRoute(lease, api).run)
        await anyio.wait_all_tasks_blocked()
        assert api.objects == {}
        lease.renew()
        await anyio.wait_all_tasks_blocked()
        assert _ready(api.slice("pynixd")) == [(POD.ip, True)]
        group.cancel_scope.cancel()


def test_a_slice_differs_only_in_what_pynixd_writes() -> None:
    desired = endpoint_slice("pynixd", POD, {"ssh": 22}, ready=True)
    live = copy.deepcopy(desired)
    live["metadata"]["labels"]["extra"] = "added by an operator"
    live["metadata"]["generation"] = 3
    assert not differs(desired, live)
    live["endpoints"][0]["conditions"]["ready"] = False
    assert differs(desired, live)


def _settings(**pod: str) -> PynixdSettings:
    return PynixdSettings.model_validate(
        {
            "stores": {
                "local": {
                    "type": "local-socket",
                    "managed": True,
                    "postgres": {
                        "conninfo": "postgresql:///pynixd",
                        "lease": {"kubernetes": {"services": ["pynixd"], "ports": {"ssh": 22}}},
                    },
                }
            },
            **pod,
        }
    )


@pytest.mark.parametrize("missing", [("pod_ip",), ("pod_name", "pod_uid", "pod_namespace")])
def test_a_route_without_the_pod_s_address_is_refused(missing: tuple[str, ...]) -> None:
    pod = {"pod_name": "pynixd-0", "pod_uid": "u", "pod_ip": "10.0.0.10", "pod_namespace": "nixkube"}
    assert Pod.of(_settings(**pod)) == POD
    for name in missing:
        del pod[name]
    with pytest.raises(ValidationError, match=f"lease.kubernetes needs {missing[0]}"):
        _settings(**pod)
