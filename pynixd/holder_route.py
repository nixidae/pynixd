"""The lease holder steers its Kubernetes Services: ``docs/design/kubernetes-ha-routing.md``.

The holder writes one EndpointSlice per selector-less Service, with its own pod address, and mirrors the PostgreSQL
lease into a Kubernetes Lease. No object here fences a write: the PostgreSQL epoch does. So each write checks that
this instance still holds the lease, and each update names the ``resourceVersion`` it read, so a holder that froze
and thawed cannot overwrite what the next holder wrote.

A failed or unanswered call is logged, and the next renew tries again. It never ends the daemon.
"""

from __future__ import annotations

import copy
import datetime
import json
from dataclasses import dataclass
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, Final

import anyio
import httpx
import kr8s
import kr8s.asyncio
import structlog

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pynixd_store.lease import Lease

    from .config import KubernetesRouteSpec, PynixdSettings

log = structlog.get_logger(__name__)

type Manifest = dict[str, Any]
"""A Kubernetes object as JSON: its schema is the API server's."""

MANAGED_BY: Final = "pynixd"
"""``endpointslice.kubernetes.io/managed-by``: the EndpointSlice controller leaves a slice with another value alone."""
SLICES: Final = "discovery.k8s.io/v1"
LEASES: Final = "coordination.k8s.io/v1"
CALL_SECONDS: Final = 5.0
"""The bound of one API call: a renew period, so a slow API server delays no more than one round."""
_FAILURES: Final = (kr8s.ServerError, kr8s.APITimeoutError, kr8s.ConnectionClosedError, httpx.HTTPError, OSError)


class RouteError(Exception):
    """A write that did not happen this round. The next renew tries again."""


@dataclass(frozen=True, slots=True)
class Pod:
    """This pod, from the downward API."""

    name: str
    ip: str
    namespace: str

    @classmethod
    def of(cls, settings: PynixdSettings) -> Pod:
        if settings.pod_name is None or settings.pod_ip is None or settings.pod_namespace is None:
            raise RouteError("lease.kubernetes needs pod_name, pod_ip and pod_namespace")
        return cls(settings.pod_name, settings.pod_ip, settings.pod_namespace)


def slice_name(service: str) -> str:
    return f"{service}-holder"


def endpoint_slice(service: str, pod: Pod, ports: Mapping[str, int], *, ready: bool) -> Manifest:
    """The EndpointSlice of *service* with one endpoint, *pod*. A selector-less Service matches its ports by name."""
    return {
        "apiVersion": SLICES,
        "kind": "EndpointSlice",
        "metadata": {
            "name": slice_name(service),
            "namespace": pod.namespace,
            "labels": {"kubernetes.io/service-name": service, "endpointslice.kubernetes.io/managed-by": MANAGED_BY},
        },
        "addressType": "IPv6" if ":" in pod.ip else "IPv4",
        "endpoints": [
            {
                "addresses": [pod.ip],
                "conditions": {"ready": ready, "serving": ready, "terminating": False},
                "targetRef": {"kind": "Pod", "name": pod.name, "namespace": pod.namespace},
            }
        ],
        "ports": [{"name": name, "port": port, "protocol": "TCP"} for name, port in sorted(ports.items())],
    }


def _micro_time(now: datetime.datetime) -> str:
    return now.astimezone(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def lease_mirror(name: str, pod: Pod, epoch: int, ttl: float, now: datetime.datetime) -> Manifest:
    """The Kubernetes Lease that mirrors the PostgreSQL lease: holder, epoch as ``leaseTransitions``, last renew."""
    return {
        "apiVersion": LEASES,
        "kind": "Lease",
        "metadata": {"name": name, "namespace": pod.namespace, "labels": {"app.kubernetes.io/managed-by": MANAGED_BY}},
        "spec": {
            "holderIdentity": pod.name,
            "leaseDurationSeconds": max(1, round(ttl)),
            "leaseTransitions": epoch,
            "renewTime": _micro_time(now),
        },
    }


def differs(desired: Manifest, live: Manifest) -> bool:
    """Whether *live* lacks what *desired* says: its labels, endpoints and ports. Fields the server adds count not."""
    labels: Manifest = live.get("metadata", {}).get("labels") or {}
    if any(labels.get(key) != value for key, value in desired["metadata"]["labels"].items()):
        return True
    return any(live.get(key) != desired[key] for key in ("addressType", "endpoints", "ports"))


def names_pod(live: Manifest, pod: Pod) -> bool:
    """Whether *live* routes to *pod*, ready."""
    return any(
        pod.ip in endpoint.get("addresses", []) and endpoint.get("conditions", {}).get("ready", True)
        for endpoint in live.get("endpoints") or []
    )


def updated(desired: Manifest, live: Manifest) -> Manifest:
    """*desired* as an update of *live*: its ``resourceVersion``, so the API server refuses it if *live* changed."""
    body = copy.deepcopy(desired)
    body["metadata"]["resourceVersion"] = live["metadata"]["resourceVersion"]
    return body


class HolderRoute:
    """The holder's EndpointSlices and Lease mirror, written while *lease* holds."""

    def __init__(self, spec: KubernetesRouteSpec, lease: Lease, pod: Pod) -> None:
        self.spec = spec
        self.lease = lease
        self.pod = pod
        self._api: kr8s.asyncio.Api | None = None

    async def _client(self) -> kr8s.asyncio.Api:
        if self._api is None:
            try:
                api = await kr8s.asyncio.api(namespace=self.pod.namespace)
            except ValueError as error:
                raise RouteError(f"no Kubernetes API: {error}") from error
            api.timeout = httpx.Timeout(CALL_SECONDS)
            self._api = api
        return self._api

    async def _call(self, method: str, version: str, url: str, body: Manifest | None = None) -> tuple[int, Manifest]:
        api = await self._client()
        content = None if body is None else json.dumps(body)
        try:
            with anyio.fail_after(CALL_SECONDS):
                async with api.call_api(
                    method,
                    version=version,
                    url=url,
                    namespace=self.pod.namespace,
                    content=content,
                    raise_for_status=False,
                ) as response:
                    answer: Manifest = response.json() if response.content else {}
                    status = response.status_code
        except TimeoutError as error:
            raise RouteError(f"{method} {url}: no answer in {CALL_SECONDS:g} s") from error
        except _FAILURES as error:
            raise RouteError(f"{method} {url}: {type(error).__name__}: {error}") from error
        if status >= HTTPStatus.BAD_REQUEST and status not in {HTTPStatus.NOT_FOUND, HTTPStatus.CONFLICT}:
            raise RouteError(f"{method} {url}: HTTP {status}: {answer.get('message', '')}")
        return status, answer

    def _holds(self) -> bool:
        return self.lease.epoch is not None

    async def _put(self, version: str, kind: str, desired: Manifest, *, always: bool) -> str:
        """Create *desired*, or update it where it differs (*always*: on each call). Answers what it did."""
        name = desired["metadata"]["name"]
        status, live = await self._call("GET", version, f"{kind}/{name}")
        if not self._holds():
            return "not held"
        if status == HTTPStatus.NOT_FOUND:
            status, _ = await self._call("POST", version, kind, desired)
            return "conflict" if status == HTTPStatus.CONFLICT else "created"
        if not always and not differs(desired, live):
            return "unchanged"
        status, _ = await self._call("PUT", version, f"{kind}/{name}", updated(desired, live))
        return "conflict" if status == HTTPStatus.CONFLICT else "updated"

    async def assert_route(self) -> None:
        """Point each Service at this pod and mirror the lease, if this instance still holds it."""
        epoch = self.lease.epoch
        if epoch is None:
            return
        for service in self.spec.services:
            outcome = await self._put(
                SLICES, "endpointslices", endpoint_slice(service, self.pod, self.spec.ports, ready=True), always=False
            )
            if outcome in {"created", "updated", "conflict"}:
                log.info("holder_route_slice", service=service, outcome=outcome, address=self.pod.ip, epoch=epoch)
        if self.spec.lease_name is not None:
            mirror = lease_mirror(
                self.spec.lease_name, self.pod, epoch, self.lease.timing.ttl, datetime.datetime.now(datetime.UTC)
            )
            outcome = await self._put(LEASES, "leases", mirror, always=True)
            if outcome == "conflict":
                log.info("holder_route_lease", outcome=outcome, epoch=epoch)

    async def _round(self) -> None:
        try:
            await self.assert_route()
        except RouteError as error:
            log.warning("holder_route_failed", error=str(error))

    async def run(self) -> None:
        """Write at once, then again after each renew, until cancelled."""
        await self._round()
        while True:
            await self.lease.renewed()
            await self._round()

    async def withdraw(self) -> None:
        """Mark this pod's endpoint not ready, before the stores close: clients stop at once.

        Only while the lease holds and only a slice that still names this pod: on the way out after a lost lease
        the slice may already name the next holder.
        """
        with anyio.CancelScope(shield=True), anyio.move_on_after(CALL_SECONDS):
            for service in self.spec.services:
                try:
                    status, live = await self._call("GET", SLICES, f"endpointslices/{slice_name(service)}")
                    if status == HTTPStatus.NOT_FOUND or not names_pod(live, self.pod) or not self._holds():
                        continue
                    desired = endpoint_slice(service, self.pod, self.spec.ports, ready=False)
                    status, _ = await self._call(
                        "PUT", SLICES, f"endpointslices/{slice_name(service)}", updated(desired, live)
                    )
                    log.info("holder_route_withdrawn", service=service, conflict=status == HTTPStatus.CONFLICT)
                except RouteError as error:
                    log.warning("holder_route_withdraw_failed", service=service, error=str(error))
