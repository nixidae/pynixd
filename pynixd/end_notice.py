"""When AWS takes this machine back: the notice is in EC2's metadata service. ``docs/design/end-notice.md``, step 3."""

from __future__ import annotations

import json
import time
from datetime import datetime
from http import HTTPStatus
from typing import TYPE_CHECKING, Final

import aiohttp
import anyio
import structlog

from .exceptions import error_text

if TYPE_CHECKING:
    from collections.abc import Callable

log = structlog.get_logger(__name__)

EC2: Final = "ec2"
""":attr:`Lease.end_notice <pynixd.provisioning.ticket.Lease.end_notice>` of a machine that finds its notice here."""
METADATA_URL: Final = "http://169.254.169.254/latest"
LOOK_SECONDS: Final = 2.0
"""Between two looks: the service has nothing to wait on. AWS advises 5 s of the 120."""
ANSWER_SECONDS: Final = 2.0
NOTICE_SECONDS: Final = 120.0
"""What AWS gives a machine, and so the most that a notice can say here: this machine's clock may be wrong."""
TOKEN_SECONDS: Final = 21600


def seconds_left(answer: str, now: float) -> float:
    """What ``spot/instance-action`` leaves the machine at *now*, a wall clock: all of the notice when the answer is not
    readable, as there is no other reason for one."""
    try:
        ends_at = datetime.fromisoformat(json.loads(answer)["time"]).timestamp()
    except (ValueError, TypeError, KeyError):
        log.warning("end_notice_not_readable", answer=answer[:200])
        return NOTICE_SECONDS
    return min(max(ends_at - now, 0.0), NOTICE_SECONDS)


class EndNotice:
    """Looks for the notice from the moment that :meth:`look` says so, and keeps the first one."""

    def __init__(self, url: str | None = None, clock: Callable[[], float] = time.time) -> None:
        self._url = url or METADATA_URL
        self._clock = clock
        self._looks = anyio.Event()
        self._ends_at: float | None = None
        self.listeners: list[Callable[[], None]] = []
        """Called once, as the notice comes."""
        if url is not None:
            self.look()

    def look(self) -> None:
        self._looks.set()

    @property
    def ends_in(self) -> float | None:
        """The seconds until the machine ends, or ``None`` without a notice."""
        return None if self._ends_at is None else max(self._ends_at - anyio.current_time(), 0.0)

    async def run(self) -> None:
        """Return once the notice is here."""
        await self._looks.wait()
        answer = await self._wait_for_it()
        left = seconds_left(answer, self._clock())
        self._ends_at = anyio.current_time() + left
        log.warning("end_notice", seconds=round(left, 1))
        for listener in self.listeners:
            listener()

    async def _wait_for_it(self) -> str:
        token: str | None = None
        silent = False
        timeout = aiohttp.ClientTimeout(total=ANSWER_SECONDS)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            while True:
                try:
                    if token is None:
                        token = await self._token(session)
                    async with session.get(
                        f"{self._url}/meta-data/spot/instance-action", headers={"X-aws-ec2-metadata-token": token}
                    ) as response:
                        if response.status == HTTPStatus.OK:
                            return await response.text()
                        if response.status == HTTPStatus.UNAUTHORIZED:
                            token = None
                        elif response.status != HTTPStatus.NOT_FOUND:
                            response.raise_for_status()
                    silent = False
                except (aiohttp.ClientError, TimeoutError, OSError, ValueError) as error:
                    if not silent:
                        # Once: the controller asks AWS too.
                        log.warning("end_notice_unanswered", url=self._url, error=error_text(error))
                    silent = True
                await anyio.sleep(LOOK_SECONDS)

    async def _token(self, session: aiohttp.ClientSession) -> str:
        headers = {"X-aws-ec2-metadata-token-ttl-seconds": str(TOKEN_SECONDS)}
        async with session.put(f"{self._url}/api/token", headers=headers) as response:
            response.raise_for_status()
            return await response.text()
