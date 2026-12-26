"""What the GitHub Actions phases share: the fake's view of its runs. nixidae/nixidae#1473."""

from __future__ import annotations

import json
from http import HTTPStatus
from typing import TYPE_CHECKING, Any

from cloud_helpers import until

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine

RUN_NAME_PREFIX = "pynixd-builder "


def fake(settings: Mapping[str, str], path: str) -> str:
    return f"http://127.0.0.1:{settings['gha_port']}{path}"


async def runs(vm: Machine, settings: Mapping[str, str]) -> list[dict[str, Any]]:
    """Every run the fake dispatched, oldest first, with its inputs and its guest."""
    answer = await vm.net.http(fake(settings, "/_fake/runs"))
    assert answer["status"] == HTTPStatus.OK, answer
    return list(json.loads(answer["body"]))


def pool_of(run: Mapping[str, Any]) -> str:
    return str(json.loads(str(run["display_title"]).removeprefix(RUN_NAME_PREFIX))["pynixd-pool"])


async def pool_runs(vm: Machine, settings: Mapping[str, str], pool: str) -> list[dict[str, Any]]:
    return [run for run in await runs(vm, settings) if pool_of(run) == pool]


async def completed(vm: Machine, settings: Mapping[str, str], run_id: int, timeout: float) -> dict[str, Any]:
    """Run *run_id* once it has completed."""
    found: dict[str, Any] = {}

    async def done() -> bool:
        nonlocal found
        [found] = [run for run in await runs(vm, settings) if run["id"] == run_id]
        return found["status"] == "completed"

    await until(done, timeout)
    return found


async def _tell(vm: Machine, settings: Mapping[str, str], path: str, said: Mapping[str, str | bool]) -> None:
    answer = await vm.net.http(
        fake(settings, path),
        method="POST",
        headers={"Content-Type": "application/json"},
        body=json.dumps(said).encode(),
    )
    assert HTTPStatus(answer["status"]).is_success, answer


async def refuse_cancel(vm: Machine, settings: Mapping[str, str], refuse: bool) -> None:
    await _tell(vm, settings, "/_fake/refuse-cancel", {"refuse": refuse})


async def set_ticket_key(vm: Machine, settings: Mapping[str, str], key: str) -> None:
    await _tell(vm, settings, "/_fake/secrets", {"PYNIXD_TICKET_KEY": key})
