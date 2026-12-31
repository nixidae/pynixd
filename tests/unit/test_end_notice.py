"""A machine reads in EC2's metadata service when AWS takes it back. ``pynixd/end_notice.py``."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from http import HTTPStatus
from typing import TYPE_CHECKING

import anyio
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from structlog.testing import capture_logs

from pynixd import end_notice
from pynixd.end_notice import EndNotice

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

NOW = datetime(2026, 12, 31, 8, 20, tzinfo=UTC).timestamp()


def _action(seconds: float) -> str:
    ends_at = datetime.fromtimestamp(NOW + seconds, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return json.dumps({"action": "terminate", "time": ends_at})


class _Metadata:
    """The metadata service: 404 until there is a notice, and only for a token that it gave."""

    def __init__(self) -> None:
        self.action: str | None = None
        self.tokens = 0
        self.looks = 0
        self.expired: set[str] = set()
        self.refuses = False
        self.looked = anyio.Event()

    async def token(self, request: web.Request) -> web.Response:
        assert request.headers["X-aws-ec2-metadata-token-ttl-seconds"]
        if self.refuses:
            return web.Response(status=HTTPStatus.SERVICE_UNAVAILABLE)
        self.tokens += 1
        return web.Response(text=f"token-{self.tokens}")

    async def instance_action(self, request: web.Request) -> web.Response:
        self.looks += 1
        self.looked.set()
        self.looked = anyio.Event()
        token = request.headers.get("X-aws-ec2-metadata-token", "")
        if token in self.expired or token != f"token-{self.tokens}":
            return web.Response(status=HTTPStatus.UNAUTHORIZED)
        if self.action is None:
            return web.Response(status=HTTPStatus.NOT_FOUND)
        return web.Response(text=self.action)

    async def looks_again(self) -> None:
        with anyio.fail_after(10):
            await self.looked.wait()


@pytest.fixture
async def metadata(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[_Metadata, str]]:
    monkeypatch.setattr(end_notice, "LOOK_SECONDS", 0.01)
    service = _Metadata()
    app = web.Application()
    app.router.add_put("/latest/api/token", service.token)
    app.router.add_get("/latest/meta-data/spot/instance-action", service.instance_action)
    async with TestServer(app) as server:
        yield service, str(server.make_url("/latest"))


async def _hears(url: str) -> float:
    notice = EndNotice(url, clock=lambda: NOW)
    heard: list[float | None] = []
    notice.listeners.append(lambda: heard.append(notice.ends_in))
    with anyio.fail_after(10):
        await notice.run()
    [ends_in] = heard
    assert ends_in is not None
    return ends_in


async def test_the_notice_says_when_the_machine_ends(metadata: tuple[_Metadata, str]) -> None:
    service, url = metadata
    notice = EndNotice(url, clock=lambda: NOW)
    async with anyio.create_task_group() as tg:
        tg.start_soon(notice.run)
        await service.looks_again()
        await service.looks_again()
        assert notice.ends_in is None
        service.action = _action(100)
    assert notice.ends_in == pytest.approx(100, abs=3)
    assert service.tokens == 1


@pytest.mark.parametrize(
    ("action", "left"),
    [
        (_action(-30), 0),
        (_action(3600), 120),
        ("no JSON", 120),
        ('{"action": "stop"}', 120),
        ('{"action": "stop", "time": 7}', 120),
        ("[]", 120),
    ],
    ids=["past", "a clock that is wrong", "no JSON", "no time", "no text", "no object"],
)
async def test_a_notice_counts_whatever_its_time_says(
    metadata: tuple[_Metadata, str], action: str, left: float
) -> None:
    service, url = metadata
    service.action = action
    assert await _hears(url) == pytest.approx(left, abs=3)


async def test_a_token_that_ends_is_asked_for_again(metadata: tuple[_Metadata, str]) -> None:
    service, url = metadata
    service.action = _action(100)
    service.expired = {"token-1"}
    assert await _hears(url) == pytest.approx(100, abs=3)
    assert service.tokens == 2


async def test_a_service_that_does_not_answer_is_named_once_and_asked_again(metadata: tuple[_Metadata, str]) -> None:
    service, url = metadata
    service.refuses = True
    notice = EndNotice(url, clock=lambda: NOW)
    with capture_logs() as logs:
        async with anyio.create_task_group() as tg:
            tg.start_soon(notice.run)
            await anyio.sleep(0.2)
            service.action = _action(100)
            service.refuses = False
    assert notice.ends_in is not None
    assert [one["event"] for one in logs] == ["end_notice_unanswered", "end_notice"]


async def test_a_machine_looks_only_when_its_controller_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    asked = anyio.Event()

    async def wait_for_it(_self: EndNotice) -> str:
        asked.set()
        return _action(60)

    monkeypatch.setattr(EndNotice, "_wait_for_it", wait_for_it)
    notice = EndNotice(clock=lambda: NOW)
    async with anyio.create_task_group() as tg:
        tg.start_soon(notice.run)
        await anyio.wait_all_tasks_blocked()
        assert not asked.is_set()
        notice.look()
    assert notice.ends_in == pytest.approx(60, abs=3)
