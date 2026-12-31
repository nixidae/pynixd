"""A build through pynixd reaches VictoriaTraces as one trace (nixidae/nixidae#1570).

pynixd sends OTLP/HTTP to the server's `/insert/opentelemetry/v1/traces`; the test reads the trace back through
the Jaeger API, as an agent on dynhetz reads sg1's.
"""

from __future__ import annotations

import contextlib
import importlib
import json
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import asyncssh
import httpx
import pytest
import structlog

from nix_daemon_protocol.ids import StoreId
from pynixd import Server, builder_spans, reverse_server
from pynixd.config import (
    DeveloperSettings,
    ExternalUnixStoreSpec,
    PlacementTraceSettings,
    SSHSubprocessStoreSpec,
    TracingSettings,
)
from pynixd.reverse_server import Admitted
from pynixd.serde import BuildMode, BuildPathsWithResultsRequest, BuildResultStatus, DerivedPath
from pynixd.store import ExternalUnixStore, SSHSubprocessStore, Store, local_store_for
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import relayed_daemon
from tests._conftest.victoriatraces import victoriatraces
from tests.conftest import NIX_BIN, STORE_PREFIX, make_test_spec, rmtree_robust, run_subproc
from tests.functional.test_reverse_store import (
    _CONTROLLER_STORE,
    _builder_settings,
    _controller_without_local_builds,
    _keypair,
    _wait_for_builder,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Collection

    from pynixd.config import LocalSocketStoreSpec

NAME = "traced-build"
BUILD = (
    f'derivation {{ name = "{NAME}"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo > $out" ]; }'
)


@pytest.fixture
async def traces(tmp_path: Path) -> AsyncIterator[str]:
    data = tmp_path / "victoriatraces"
    await anyio.Path(data).mkdir()
    async with victoriatraces(data) as url:
        yield url


async def _trace_of(
    url: str, service: str, roots: int = 1, ops: Collection[str] = ("BuildPathsWithResults",)
) -> list[dict[str, Any]]:  # Any: Jaeger's JSON
    """The spans of the traces of *service* that hold a build, once *roots* spans named `build NAME` and the
    spans of *ops* arrived.

    An operation's span ends after the build spans under it, so it can be searchable later than they are.
    The evaluation that writes the `.drv` is a trace of its own: an `AddToStore` operation.
    """
    # A search without a time range returned nothing on sg1's VictoriaTraces, with the trace in the store.
    now_us = time.time_ns() // 1000
    window: dict[str, str | int] = {"service": service, "start": now_us - 3600 * 10**6, "end": now_us + 3600 * 10**6}
    async with httpx.AsyncClient(base_url=url, timeout=5) as client:
        # Nothing tells a reader that a span is searchable, so this asks until it is.
        with anyio.fail_after(30):
            while True:
                response = await client.get("/select/jaeger/api/traces", params=window)
                response.raise_for_status()
                found: list[dict[str, Any]] = response.json()["data"] or []
                builds = [t for t in found if any(s["operationName"] == f"build {NAME}" for s in t["spans"])]
                spans = [span for trace in builds for span in trace["spans"]]
                names = [span["operationName"] for span in spans]
                if names.count(f"build {NAME}") >= roots and set(ops) <= set(names):
                    return spans
                await anyio.sleep(0.2)


def _tags(span: dict[str, Any]) -> dict[str, Any]:  # Any: Jaeger tag values are strings, numbers or booleans
    return {tag["key"]: tag["value"] for tag in span["tags"]}


def _parent(span: dict[str, Any]) -> str | None:
    return next((ref["spanID"] for ref in span["references"] if ref["refType"] == "CHILD_OF"), None)


def _tracing(traces: str, service: str) -> TracingSettings:
    return TracingSettings(
        endpoint=f"{traces}/insert/opentelemetry/v1/traces", service_name=service, schedule_delay=0.1
    )


def _spec(store_id: str, root: Path, **spec: Any) -> LocalSocketStoreSpec:  # Any: `make_test_spec`'s keyword fields
    return make_test_spec(
        store_id=store_id, store_path=root, no_probe=True, nix_config=for_test_store(substituters=()), **spec
    )


@contextlib.asynccontextmanager
async def _relayed(store_id: str, root: Path) -> AsyncIterator[Store]:
    """A store pynixd relays to a Nix daemon, which builds: a build's spans as a remote builder makes them."""
    async with relayed_daemon(_spec(store_id, root)) as relay:
        yield relay.to_store(store_id)


async def _build_through(socket: Path, root: Path) -> str:
    """Evaluate the derivation into the store behind *socket* and build it there; the `.drv` path."""
    _rc, drv, _err, _both = await run_subproc(
        [
            NIX_BIN,
            "eval",
            "--store",
            f"unix://{socket}?root={root}",
            "--impure",
            "--raw",
            "--expr",
            f"({BUILD}).drvPath",
        ]
    )
    client_spec = ExternalUnixStoreSpec(store_id=StoreId("client"), socket_path=socket, store_path=root)
    async with ExternalUnixStore(client_spec) as client:
        request = BuildPathsWithResultsRequest(
            derived_paths=[DerivedPath(f"{drv.strip()}!*")], build_mode=BuildMode.NORMAL
        )
        response = await client.call(request, skip_probe=True)
    [keyed] = response.results
    assert keyed.result.status == BuildResultStatus.BUILT, keyed.result
    return drv.strip()


async def test_a_build_reaches_victoriatraces_as_one_trace(tmp_path: Path, traces: str) -> None:
    root = tmp_path / "store"
    socket = tmp_path / "pynixd.sock"
    service = f"pynixd-test-{uuid.uuid4().hex[:8]}"
    async with (
        _relayed("local", root) as local,
        Server(
            stores={StoreId("local"): local},
            unix_path=socket,
            ssh_port=None,
            http_port=None,
            tracing=_tracing(traces, service),
        ),
    ):
        drv = await _build_through(socket, root)

    spans = await _trace_of(traces, service)

    by_name = {span["operationName"]: span for span in spans}
    op, build = by_name["BuildPathsWithResults"], by_name[f"build {NAME}"]
    attempt, phase = by_name["attempt"], by_name["build"]
    assert len({span["traceID"] for span in spans}) == 1
    assert _parent(build) == op["spanID"], "the build nests under the operation that asked for it"
    assert _tags(op)["pynixd.transport"] == "unix"
    assert _tags(op)["pynixd.session"]
    assert _tags(op)["pynixd.user"]
    assert _parent(attempt) == build["spanID"]
    assert _parent(phase) == attempt["spanID"]
    assert _tags(build)["pynixd.ending"] == "built"
    assert _tags(build)["pynixd.drv_path"] == drv
    assert _tags(attempt)["pynixd.store"] == "local"


async def _ask(url: str, query: str, rows: int) -> list[dict[str, str]]:
    """The answer to the LogsQL *query*, once it has *rows* rows."""
    async with httpx.AsyncClient(base_url=url, timeout=5) as client:
        with anyio.fail_after(30):
            while True:  # Polled: a span is searchable when it is.
                response = await client.post("/select/logsql/query", data={"query": query})
                response.raise_for_status()
                found = [json.loads(line) for line in response.text.splitlines()]
                if len(found) >= rows:
                    return found
                await anyio.sleep(0.2)


async def test_the_queries_of_the_guide_answer_from_victoriatraces(
    tmp_path: Path, traces: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``docs/guides/monitoring.md``: why a build went where it did, and how often each store was left out. And the load
    test reads its decisions and costs here (``loadtest/traces.py``)."""
    service = f"pynixd-test-{uuid.uuid4().hex[:8]}"
    root, socket = tmp_path / "store", tmp_path / "pynixd.sock"
    other = _spec("other", tmp_path / "other", last_resort=True)
    async with (
        _relayed("local", root) as local,
        Server(
            stores={StoreId("local"): local, StoreId("other"): local_store_for(other)},
            unix_path=socket,
            ssh_port=None,
            http_port=None,
            tracing=_tracing(traces, service),
            placement_trace=PlacementTraceSettings(enabled=True),
        ) as server,
    ):
        with anyio.fail_after(10):
            while "other" not in server.stores:  # The server adds its stores in the background, and says nothing.
                await anyio.sleep(0.05)
        drv = await _build_through(socket, root)

    stores = await _ask(
        traces,
        f'_time:1h "resource_attr:service.name":="{service}" name:="placement" "span_attr:pynixd.drv_path":="{drv}"'
        ' | unroll by ("span_attr:pynixd.candidates") | unpack_json from "span_attr:pynixd.candidates"'
        ' | fields _time, "span_attr:pynixd.outcome", storeId, rank, reason, finalScore, totalMs',
        rows=2,
    )
    by_store = {row["storeId"]: row for row in stores}
    assert by_store["local"]["span_attr:pynixd.outcome"] == "assigned"
    assert by_store["local"]["rank"] == "0"
    assert float(by_store["local"]["finalScore"])
    assert by_store["other"]["reason"] == "last resort, and another store can build it"
    assert "rank" not in by_store["other"]

    monkeypatch.syspath_prepend(Path(__file__).parents[2] / "loadtest")
    rows, missing = await importlib.import_module("traces").read(traces, None, service, [drv], {drv}, time.time() - 600)
    assert missing == 0
    [row] = rows
    assert (row["drvPath"], row["outcome"], row["chosenStoreId"], row["ending"]) == (drv, "assigned", "local", "built")
    assert row["queuedMs"] >= 0
    assert row["buildMs"] >= 0

    left_out = await _ask(
        traces,
        f'_time:1h "resource_attr:service.name":="{service}" name:="placement"'
        ' | unroll by ("span_attr:pynixd.candidates") | unpack_json from "span_attr:pynixd.candidates"'
        " | filter -rank:* | stats by (storeId, reason) count() n | sort by (n desc)",
        rows=1,
    )
    assert [(row["storeId"], row["n"]) for row in left_out] == [("other", "1")]


async def test_a_build_is_told_in_the_log(tmp_path: Path) -> None:
    """``developer.trace`` needs no collector, and a server without it ends the traces of the one before."""
    root, socket = tmp_path / "store", tmp_path / "pynixd.sock"
    for trace, wanted in (["builds", "scheduling"], {"builds", "scheduling"}), ([], set()):
        with structlog.testing.capture_logs() as lines:
            async with (
                _relayed("local", root / str(len(trace))) as local,
                Server(
                    stores={StoreId("local"): local},
                    unix_path=socket,
                    ssh_port=None,
                    http_port=None,
                    developer=DeveloperSettings.model_validate({"trace": trace}),
                ),
            ):
                drv = await _build_through(socket, root / str(len(trace)))
        told = [line for line in lines if "trace" in line]
        assert {line["trace"] for line in told} == wanted
        if wanted:
            ours = [line for line in told if line["drv"] == drv]
            assert [line["ending"] for line in ours if line["event"] == "build_ended"] == ["built"]
            assert "local" in {line["store"] for line in ours if line["event"] == "placement"}


async def test_a_build_on_a_pynixd_builder_is_part_of_the_controller_s_trace(tmp_path: Path, traces: str) -> None:
    """A sends the build to B over SSH, with its build phase's `traceparent`; B's operation nests under it."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    admin_keys = anyio.Path(tmp_path / "admin_keys")
    await admin_keys.write_bytes(key.export_public_key())
    run = uuid.uuid4().hex[:8]
    controller, builder = f"pynixd-controller-{run}", f"pynixd-builder-{run}"
    async with (
        _relayed("b-local", tmp_path / "store-b") as local_b,
        Server(
            stores={StoreId("local"): local_b},
            ssh_port=0,
            http_port=None,
            ssh_admin_keys=[Path(admin_keys)],
            tracing=_tracing(traces, builder),
        ) as server_b,
    ):
        remote = SSHSubprocessStore(
            SSHSubprocessStoreSpec(
                store_id=StoreId("builder-b"),
                host="127.0.0.1",
                port=server_b.port,
                username=server_b.username,
                client_keys=[key],
                # A server this test started on the loopback interface: there is no host key to pin.
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
            )
        )
        root_a, socket_a = tmp_path / "store-a", tmp_path / "a.sock"
        async with Server(
            # `no_schedule`: A has two stores that build, and the test is about the one behind SSH.
            stores={
                StoreId("local"): local_store_for(_spec("a-local", root_a, no_schedule=True)),
                StoreId("builder-b"): remote,
            },
            unix_path=socket_a,
            ssh_port=None,
            http_port=None,
            tracing=_tracing(traces, controller),
        ) as server_a:
            with anyio.fail_after(10):
                while "builder-b" not in server_a.stores:  # A adds its stores in the background, and says nothing.
                    await anyio.sleep(0.05)
            await _build_through(socket_a, root_a)

    spans = await _trace_of(traces, controller, roots=2, ops=("BuildPathsWithResults", "BuildDerivation"))

    roots = [s for s in spans if s["operationName"] == f"build {NAME}"]
    phases = {s["spanID"] for s in spans if s["operationName"] == "build"}
    [op_b] = [s for s in spans if s["operationName"] == "BuildDerivation"]
    [op_a] = [s for s in spans if s["operationName"] == "BuildPathsWithResults"]
    build_a = next(s for s in roots if _parent(s) == op_a["spanID"])
    build_b = next(s for s in roots if s is not build_a)
    assert len({span["traceID"] for span in spans}) == 1
    assert _parent(op_b) in phases, "B's operation nests under A's build phase"
    assert _parent(build_b) == op_b["spanID"]
    assert _tags(op_b)["pynixd.transport"] == "ssh"
    pulls = {s["spanID"] for s in spans if s["operationName"] == "outputs"}
    assert any(s["operationName"] == "NarFromPath" and _parent(s) in pulls for s in spans), (
        "so does the read of its output"
    )
    assert _parent(op_a) is None


async def test_a_rented_machine_s_spans_are_part_of_the_build_s_trace(
    tmp_path: Path, traces: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``docs/design/builder-traces.md``: the machine has no collector. Its controller fetches its spans, the last ones as it
    removes the machine, and says where they are from."""
    # So only the last question brings the build's spans.
    monkeypatch.setattr(builder_spans, "ASK_SECONDS", 3600)

    async def admit(reg: dict[str, Any], *_args: object, **_kwargs: object) -> Admitted:
        return Admitted(StoreId(reg["store_id"]), pool="rented")

    monkeypatch.setattr(reverse_server, "admit", admit)
    run = uuid.uuid4().hex[:8]
    machine, service = f"rented-{run}", f"pynixd-controller-{run}"
    priv, pub = _keypair(tmp_path, "builder")
    settings, local = _controller_without_local_builds(tmp_path, pub)
    settings.tracing = _tracing(traces, service).model_copy(update={"builders": True})
    ticket = anyio.Path(tmp_path / "ticket")
    await ticket.write_text('{"token": "t"}')
    try:
        async with Server(stores={StoreId("local"): local}, settings=settings) as controller:
            assert controller.reverse_acceptor is not None
            theirs, builder = _builder_settings(tmp_path, controller.reverse_acceptor.get_port(), priv, machine)
            assert theirs.reverse_initiator is not None
            theirs.reverse_initiator.join_ticket = Path(ticket)
            async with Server(stores={StoreId("local"): builder}, settings=theirs):
                await _wait_for_builder(controller, machine)
                assert settings.unix_path is not None
                await _build_through(settings.unix_path, _CONTROLLER_STORE)
                await controller.remove_store(StoreId(machine))
    finally:
        rmtree_robust(_CONTROLLER_STORE)
        rmtree_robust(STORE_PREFIX / machine)

    spans = await _trace_of(traces, service, ops=("BuildPathsWithResults", "BuildDerivation", "NarFromPath"))
    assert len({span["traceID"] for span in spans}) == 1
    [build] = [span for span in spans if span["operationName"] == "BuildDerivation"]
    phases = {span["spanID"]: span["operationName"] for span in spans}
    assert phases[_parent(build) or ""] == "build"
    [pull, *_] = [span for span in spans if span["operationName"] == "NarFromPath"]
    assert phases[_parent(pull) or ""] == "outputs"

    async with httpx.AsyncClient(base_url=traces, timeout=5) as client:
        now_us = time.time_ns() // 1000
        window: dict[str, str | int] = {"start": now_us - 3600 * 10**6, "end": now_us + 3600 * 10**6}
        answer = await client.get("/select/jaeger/api/traces", params={"service": f"{service}-builders", **window})
        answer.raise_for_status()
    [trace] = [one for one in answer.json()["data"] if one["traceID"] == build["traceID"]]
    process = trace["processes"][next(s["processID"] for s in trace["spans"] if s["spanID"] == build["spanID"])]
    assert process["serviceName"] == f"{service}-builders"
    said = {tag["key"]: tag["value"] for tag in process["tags"]}
    assert (said["pynixd.pool"], said["pynixd.machine"]) == ("rented", machine)
