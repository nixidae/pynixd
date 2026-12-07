"""A bucket store builds nothing itself: a `BuildDerivation` that reaches it with no scheduler is refused.

The bucket holds no file on this machine (`BucketStore`), and it runs no daemon. A session in `proxy` mode, as
a reverse builder serves, sends `BuildDerivation` to the store and no scheduler.
"""

from __future__ import annotations

from pathlib import Path

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import ExternalUnixStoreSpec, LocalBinaryCacheSpec, ScheduleMode
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, BuildResultStatus, DerivationOutput
from pynixd.store import ExternalUnixStore
from pynixd.store.base import get_current_system
from pynixd.store.bucket_store import BucketStore
from pynixd_store.store_path import StorePath
from tests._conftest.config import TEST_OP_ROUTES
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

NAME = "bucket-builds-nothing"
OUT = f"/nix/store/{'1' * 32}-{NAME}"


def _request() -> BuildDerivationRequest:
    system = get_current_system()
    return BuildDerivationRequest(
        drv_path=StorePath(path=f"/nix/store/{'0' * 32}-{NAME}.drv"),
        derivation=BasicDerivation(
            outputs={"out": DerivationOutput(path=OUT, method="", hash_digest="")},
            input_srcs=set(),
            platform=system,
            builder="/bin/sh",
            args=["-c", "echo > $out"],
            env={"builder": "/bin/sh", "name": NAME, "out": OUT, "system": system},
        ),
        build_mode=BuildMode.NORMAL,
    )


async def test_a_bucket_store_runs_no_build(tmp_path: Path) -> None:
    key = tmp_path / "bucket.sec"
    _rc, secret, _stderr, _both = await run_subproc(
        [str(NIX_BIN), "key", "generate-secret", "--key-name", "bucket"], verbose=False
    )
    key.write_text(secret.strip())  # noqa: ASYNC240 -- test setup
    root = tmp_path / "central"
    store = BucketStore(
        make_test_spec(
            store_id="local",
            store_path=root,
            no_probe=True,
            daemon=False,
            op_routes={op: "pynixd" for op in TEST_OP_ROUTES},
            bucket=LocalBinaryCacheSpec(path=tmp_path / "cache", secret_key=key),
        )
    )
    socket = tmp_path / "s.sock"
    async with (
        Server(
            stores={StoreId("local"): store},
            unix_path=socket,
            ssh_port=None,
            http_port=None,
            schedule_mode=ScheduleMode.proxy,
        ),
        ExternalUnixStore(ExternalUnixStoreSpec(store_id=StoreId("client"), socket_path=socket, store_path=root)) as c,
    ):
        assert store.sandbox_builder is None
        result = (await c.call(_request(), skip_probe=True)).result
        assert result.status == BuildResultStatus.INPUT_REJECTED, (result.status, result.error_msg)
        assert "keeps no files on this machine" in result.error_msg
        # The build answered BUILT and registered the path, with no NAR object in the bucket.
        assert not await store.engine.is_valid_path_uncached(OUT)
