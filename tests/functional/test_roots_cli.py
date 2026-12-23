"""`pynixd roots` against a real daemon: groups, a what-if, and the process behind a root."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.cli import roots as roots_cli
from pynixd.store import Store, local_store_for
from pynixd_store.root_labels import PROCESSES, RESULT_LINKS
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

SIZE = 1 << 20


@pytest.fixture(autouse=True)
def _suite_logging(monkeypatch: pytest.MonkeyPatch) -> None:
    """The command's own setup caches loggers for the process, and no later test captures them again."""
    monkeypatch.setattr(roots_cli, "setup_logging", lambda settings: None)


async def _report(socket: Path, capsys: pytest.CaptureFixture[str], *argv: str) -> dict[str, Any]:
    parser = argparse.ArgumentParser()
    roots_cli.register(parser.add_subparsers())
    capsys.readouterr()
    await roots_cli._roots_main(parser.parse_args(["roots", "--json", "--socket", str(socket), *argv]))
    report: dict[str, Any] = json.loads(capsys.readouterr().out)
    return report


async def test_a_root_names_who_holds_it(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Two `result` links on one path and one more keep two paths as a group; a session of its own keeps a third."""
    store_path = tmp_path / "store"
    await anyio.Path(store_path).mkdir()
    paths = []
    for index in range(3):
        source = anyio.Path(tmp_path, f"kept-{index}")
        await source.write_bytes(bytes([index + 1]) * SIZE)
        add = [str(NIX_BIN), "store", "add-path", "--store", str(store_path), str(source)]
        _rc, stdout, _err, _both = await run_subproc(add, verbose=False)
        paths.append(stdout.strip())
    shared, own, held = paths
    now = int((await anyio.Path(tmp_path).stat()).st_mtime)
    for name, target, age in (("a/result", shared, 0), ("b/result", shared, 90000), ("c/result", own, 90000)):
        link = tmp_path / name
        await anyio.Path(link.parent).mkdir()
        realise = [str(NIX_BIN.parent / "nix-store"), "--store", str(store_path), "--realise", target]
        await run_subproc([*realise, "--add-root", str(link), "--indirect"], verbose=False)
        os.utime(link, (now - age, now - age), follow_symlinks=False)

    spec = make_test_spec(store_id="local", store_path=store_path, no_probe=True, postgres=None)
    holder = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(600)", "the-holder"],
        env={"HELD": held},
        start_new_session=True,
    )
    try:
        # Not `tmp_path`: a unix socket path holds at most 107 bytes.
        with tempfile.TemporaryDirectory(prefix="pynixd-roots-cli-") as directory:
            socket = Path(directory) / "sock"
            stores: dict[StoreId, Store] = {StoreId("local"): local_store_for(spec)}
            async with Server(stores=stores, unix_path=socket, ssh_port=None, http_port=None):
                report = await _report(socket, capsys)
                old = await _report(socket, capsys, "--without", "*/result", "--older-than", "1d")
                every = await _report(socket, capsys, "--without", "*/result")
    finally:
        holder.kill()
        holder.wait()

    links = next(group for group in report["groups"] if group["name"] == RESULT_LINKS)
    assert (links["roots"], links["exclusive_paths"]) == (3, 2)
    alone = {
        Path(row["label"]).parent.name: row["exclusive_paths"]
        for row in report["roots"]
        if row["group"] == RESULT_LINKS
    }
    assert alone == {"a": 0, "b": 0, "c": 1}
    # The new link on `shared` keeps it, so the two old links free `own` alone.
    assert (old["without"]["roots"], old["without"]["paths"]) == (2, 1)
    assert (every["without"]["roots"], every["without"]["paths"]) == (3, 2)

    (session,) = [row for row in report["roots"] if "the-holder" in row["detail"]]
    assert session["group"] == PROCESSES
    assert session["label"].endswith(f":{holder.pid}")
    assert session["exclusive_paths"] == 1
    assert session["since"] > 0
