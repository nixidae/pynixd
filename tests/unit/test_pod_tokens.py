"""A build pod's join token admits one registration, for one attempt (pynixd/docs/design/build-pod-isolation.md)."""

from __future__ import annotations

from nix_daemon_protocol.ids import StoreId
from pynixd.reverse_server import Admitted
from pynixd.store.pod_tokens import PodTokens

POD = StoreId("buildpods-x86_64-linux/pynixd-build-abc")


class _Provisioner:
    def __init__(self) -> None:
        self.asked: list[str] = []
        self.left_ids: list[StoreId] = []

    async def join(self, token: str) -> Admitted | None:
        self.asked.append(token)
        return Admitted(StoreId("launched")) if token == "launched-token" else None

    async def left(self, store_id: StoreId) -> None:
        self.left_ids.append(store_id)


async def test_a_token_admits_its_pod_once_under_the_id_central_chose() -> None:
    tokens = PodTokens()
    with tokens.expect(POD) as (token, claim):
        admitted = await tokens.join(token)
        assert admitted is not None
        assert (admitted.store_id, admitted.claim) == (POD, claim)
        # A replay, or a second pod with a copy of the Secret.
        assert await tokens.join(token) is None


async def test_a_token_admits_nothing_once_its_attempt_ended() -> None:
    tokens = PodTokens()
    with tokens.expect(POD) as (token, _claim):
        pass
    assert await tokens.join(token) is None


async def test_any_other_token_is_the_provisioner_s_and_a_pod_s_is_not() -> None:
    provisioner = _Provisioner()
    tokens = PodTokens(then=provisioner)
    with tokens.expect(POD) as (token, _claim):
        launched = await tokens.join("launched-token")
        assert launched is not None
        assert (launched.store_id, launched.claim) == (StoreId("launched"), None)
        assert await tokens.join("forged") is None
        assert await tokens.join(token) is not None
    assert provisioner.asked == ["launched-token", "forged"]
    await tokens.left(StoreId("launched"))
    assert provisioner.left_ids == [StoreId("launched")]
