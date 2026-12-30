"""BuildWithTerms (op 120) on the wire of a real pynixd: who may send it, and what a store without the terms answers
(``docs/design/build-terms.md``)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pynixd.config import ScheduleMode
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.exceptions import BackendError
from pynixd.serde import BuildResultStatus
from pynixd.store import sandbox_builder
from pynixd.store.probe import probe_request
from pynixd.terms import LEAST_MEMORY, Terms
from tests.functional._delta import client, pynixd

if TYPE_CHECKING:
    from pathlib import Path


def _asked(terms: str) -> BuildWithTermsRequest:
    plain = probe_request("terms", "riscv64-linux", "", ["-c", "echo > $out"])
    return BuildWithTermsRequest(
        drv_path=plain.drv_path, derivation=plain.derivation, build_mode=plain.build_mode, terms=terms
    )


async def test_an_untrusted_client_neither_reads_the_name_nor_may_send_it(tmp_path: Path) -> None:
    async with (
        pynixd(tmp_path, "a", optimise=False, trusted=False) as (_, socket),
        client(socket, tmp_path / "a") as peer,
    ):
        assert BuildWithTermsRequest.name not in peer.features
        with pytest.raises(BackendError, match="requires administrative privileges"):
            async with peer.build_conn() as conn:
                await conn.call(_asked(Terms(memory=LEAST_MEMORY).to_text()), raise_on_error=True)


# A machine of a pool serves the instance in front in the mode `proxy`.
@pytest.mark.parametrize("mode", [ScheduleMode.auto, ScheduleMode.proxy])
@pytest.mark.parametrize(
    ("terms", "said"),
    [
        (Terms(memory=LEAST_MEMORY).to_text(), "pynixd-memory-limit"),
        ('{"later": 1}', "cannot read the terms of the build: later: "),
    ],
)
async def test_a_store_that_cannot_hold_the_terms_builds_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, terms: str, said: str, mode: ScheduleMode
) -> None:
    monkeypatch.setattr(sandbox_builder, "limits_memory", lambda: False)
    async with pynixd(tmp_path, "a", optimise=False, mode=mode) as (_, socket), client(socket, tmp_path / "a") as peer:
        assert BuildWithTermsRequest.name in peer.features
        async with peer.build_conn() as conn:
            answer = await conn.call(_asked(terms))
    assert answer.result.status != BuildResultStatus.BUILT
    assert said in str(answer.result.error_msg)
