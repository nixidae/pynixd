"""A copy splits its paths into runs for AddMultipleToStore and single paths for a delta, in the order it got them.

The order is references first (:func:`pynixd.store.transfer._referenced_first`), and a split that reorders would send
a referrer before its reference, which nix-daemon refuses. ``docs/design/delta-transfer.md``, step 4.
"""

from __future__ import annotations

from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.serde import ContentAddress, NARHash, StorePath, Time, UnkeyedValidPathInfo
from pynixd.store.transfer import runs


def _info(name: str, size: int) -> ValidPathInfo:
    return ValidPathInfo(
        path=StorePath(path=f"/nix/store/{'0' * 32}-{name}"),
        info=UnkeyedValidPathInfo(
            deriver=None,
            nar_hash=NARHash(hash="0" * 64),
            references=set(),
            registration_time=Time(ts=1),
            nar_size=size,
            ultimate=True,
            sigs=set(),
            ca=ContentAddress(value=""),
        ),
    )


def _names(split: list[tuple[bool, list[ValidPathInfo]]]) -> list[tuple[bool, list[str]]]:
    return [(by_delta, [str(info.path).rsplit("-", 1)[-1] for info in run]) for by_delta, run in split]


def _large(info: ValidPathInfo) -> bool:
    return info.info.nar_size >= 100


def test_each_large_path_goes_alone_between_the_runs_around_it() -> None:
    infos = [_info("a", 1), _info("b", 1), _info("big", 100), _info("c", 1), _info("huge", 200), _info("other", 300)]
    assert _names(list(runs(infos, _large))) == [
        (False, ["a", "b"]),
        (True, ["big"]),
        (False, ["c"]),
        (True, ["huge"]),
        (True, ["other"]),
    ]


def test_with_no_delta_route_every_path_is_one_run() -> None:
    infos = [_info("a", 1), _info("big", 100), _info("c", 1)]
    assert _names(list(runs(infos, None))) == [(False, ["a", "big", "c"])]


def test_an_empty_selection_has_no_run() -> None:
    assert list(runs([], _large)) == []
