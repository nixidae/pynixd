"""A local store and a substitution queue small enough to decide what a probe or a deferred input sees."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.goals.engine import GoalEngine
from pynixd.serde import ContentAddress, NARHash, StorePath, Time, UnkeyedValidPathInfo
from pynixd.serde.auth import Role
from pynixd.substitution_queue import SubstitutionCandidate
from pynixd.write_router import Signatures

if TYPE_CHECKING:
    from collections.abc import Iterable


def info(path: str, *references: str, nar_size: int = 1000) -> ValidPathInfo:
    return ValidPathInfo(
        path=StorePath(path=path),
        info=UnkeyedValidPathInfo(
            deriver=None,
            nar_hash=NARHash(hash="0" * 64),
            references={StorePath(path=r) for r in references},
            registration_time=Time(ts=1),
            nar_size=nar_size,
            ultimate=False,
            sigs=set(),
            ca=ContentAddress(value=""),
        ),
    )


class Local:
    def __init__(self, valid: Iterable[str]) -> None:
        self.valid = set(valid)

    async def is_valid_path(self, path: StorePath) -> bool:
        return str(path) in self.valid


class Queue:
    """A substituter that serves *served*; an import is a failure of the test."""

    def __init__(self, served: dict[str, ValidPathInfo], *, trusted: bool = True) -> None:
        self.substituter = SimpleNamespace(
            trusted=trusted, store=SimpleNamespace(human_readable_uri=lambda: "https://cache"), store_id="cache"
        )
        self.substituter.vouches_for = lambda _info: False
        self.served = served

    def stores_with_ids(self, _ids: Iterable[str]) -> tuple[Any, ...]:
        return (self.substituter,)

    async def get_substituters(self, path: StorePath, _stores: Any, *, ca: Any = None) -> list[SubstitutionCandidate]:
        found = self.served.get(str(path))
        return [] if found is None else [SubstitutionCandidate(substituter=self.substituter, path_info=found)]  # type: ignore[arg-type]  # the fake serves the fields the goal reads

    def forget_refused(self, _path: StorePath, _store_id: str) -> None:
        pass

    async def substitute(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("nothing may be imported")


class Router:
    """The write router's signature verdict; a trusted substituter never asks for one."""

    def __init__(self, verdict: Signatures) -> None:
        self.verdict = verdict

    async def signatures(self, *_args: Any) -> Signatures:
        return self.verdict


def engine(local: Any, queue: Queue) -> GoalEngine:
    ctx = SimpleNamespace(local_store=local, scheduler=SimpleNamespace(substitution_queue=queue))
    return GoalEngine(ctx, Role.ADMIN)  # type: ignore[arg-type]  # the store and the queue are all a probe reads
