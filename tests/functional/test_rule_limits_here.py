"""A rule's limits on real builds of a stock `nix`: docs/design/rules.md, nixidae/nixidae#2410."""

from __future__ import annotations

import contextlib
import json
import os
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar

import anyio
import pytest
from pydantic import BaseModel

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_dir import real_store_dir, set_real_store_dir, set_store_dir, store_dir
from pynixd import Server
from pynixd.reach import RouteSource
from pynixd.routes import Rule
from pynixd.store import local_store_for
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from pynixd.routes import Ask, Facts

BUILDS = """{ fifo }: let
  mk = name: script: derivation {
    inherit name;
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" script ];
  };
in {
  silent = mk "silent" "read x <> ${fifo}";
  few = mk "few" "echo $NIX_BUILD_CORES > $out";
  plain = mk "plain" "read -t 4 x <> ${fifo}; echo $NIX_BUILD_CORES > $out";
}"""


@pytest.fixture(autouse=True)
def _keep_store_dirs() -> Iterator[None]:
    """A server sets the process's store directories; the session's server needs its own back."""
    saved, saved_real = store_dir(), real_store_dir()
    yield
    set_store_dir(saved)
    set_real_store_dir(saved_real)


class ByName:
    """A rule is JSON: the answer for each name."""

    options_model: ClassVar[type[BaseModel]] = BaseModel

    def __init__(self, options: object = None) -> None:
        del options

    @contextlib.asynccontextmanager
    async def open(self, text: str) -> AsyncIterator[Ask]:
        async def ask(facts: Facts) -> object:
            return json.loads(text).get(facts.drv.name, {})

        yield ask


async def test_a_rule_limits_its_builds_and_no_other_of_the_same_command(tmp_path: Path) -> None:
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    config = for_test_store(substituters=())
    config.sandbox = "false"
    # Else no rule is asked: the guest's `nix.conf` need not trust the user of the tests.
    config.trusted_users = ["*"]
    store, state, logs = tmp_path / "store", tmp_path / "var/nix", tmp_path / "var/log/nix"
    spec = make_test_spec(
        store_id="local",
        store_path=tmp_path / "pynixd",
        no_probe=True,
        nix_config=config,
        store_dir=store,
        state_dir=state,
        log_dir=logs,
    )
    env = {"NIX_STORE_DIR": str(store), "NIX_STATE_DIR": str(tmp_path / "client"), "NIX_LOG_DIR": str(logs)}
    socket = tmp_path / "s"
    server = Server(stores={StoreId("local"): local_store_for(spec)}, unix_path=socket, ssh_port=None, http_port=None)
    async with server:
        server.ctx.rule_plugin = ByName()
        rule = {"silent": {"limits": {"maxSilent": 2}}, "few": {"limits": {"cores": 3}}}
        server.ctx.host_rules = (Rule("/limits.nix", json.dumps(rule), RouteSource.HOST),)
        expr = f'({BUILDS}) {{ fifo = "{fifo}"; }}'
        nix = [NIX_BIN, "build", "--impure", "--no-link", "--json", "--keep-going", "--expr", expr]
        # The rule's 2 seconds win over the client's 600, for `silent` alone: `plain` is silent for 4 seconds.
        options = ["--store", f"unix://{socket}", "--cores", "5", "--max-silent-time", "600", "--max-jobs", "3"]
        with anyio.fail_after(40):
            code, _, err, _ = await run_subproc(
                [*nix, *options, "silent", "few", "plain"],
                expected_retcode=None,
                env=env,
                nix_config={"substituters": ""},
            )
            assert code != 0
            _, out, _, _ = await run_subproc([*nix, *options, "few", "plain"], env=env, nix_config={"substituters": ""})
    assert "timed out after 2 seconds" in err
    assert "'/limits.nix' sets maxSilent = 2" in err
    built = [Path(each["outputs"]["out"]) for each in json.loads(out)]
    assert {path.name.partition("-")[2]: path.read_text().strip() for path in built} == {"few": "3", "plain": "5"}
