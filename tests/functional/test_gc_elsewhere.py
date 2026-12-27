"""`gc_elsewhere`: pynixd in a container collects nothing from the store of its host. nixidae/nixidae#2310.

The host's roots point outside the store: `/run/current-system`, or a `result` in a home directory. A container that has
only the store sees none of those, so each such root looks stale there, and what it holds looks dead. A target that does
not exist stands for them here. Each case runs without the setting too, and then the path and the root go.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import local_store_for
from pynixd_store.collect import in_nix_test
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pathlib import Path

HIDDEN = "/home/somebody/of/the/host/result"


@pytest.mark.parametrize("elsewhere", [False, True])
@pytest.mark.parametrize(
    "command",
    [
        ("nix-store", "--gc"),
        ("nix-store", "--delete"),
        ("nix-store", "--gc", "--print-roots"),
        ("nix", "store", "gc"),
    ],
    ids=" ".join,
)
async def test_no_client_collects_the_store_of_another(
    tmp_path: Path, command: tuple[str, ...], *, elsewhere: bool
) -> None:
    root = tmp_path / "local"
    text = tmp_path / "text"
    text.write_text("held by a root that this process does not see")
    spec = make_test_spec(store_path=root, no_probe=True, gc_elsewhere=elsewhere)
    async with Server(
        stores={StoreId("local"): local_store_for(spec)},
        unix_path=tmp_path / "pynixd.sock",
        ssh_port=None,
        http_port=None,
    ):
        store = ["--store", f"unix://{tmp_path / 'pynixd.sock'}?root={root}"]
        _rc, out, _err, _both = await run_subproc([str(NIX_BIN), "store", "add-path", *store, str(text)])
        path = out.strip()
        link = root / "nix/var/nix/gcroots/auto/hidden"
        link.parent.mkdir(parents=True, exist_ok=True)
        link.symlink_to(HIDDEN)

        words = [*command, path] if command[-1] == "--delete" else [*command]
        program, *arguments = words
        rc, _out, _err, both = await run_subproc(
            [str(NIX_BIN.with_name(program)), *arguments, *store], expected_retcode=None
        )

    only_lists = "--print-roots" in command
    here = root / path.lstrip("/")
    if elsewhere:
        assert link.is_symlink(), both
        assert here.exists(), both
        assert (rc == 0) is only_lists, both
        assert only_lists or "another process collects it" in both
    else:
        assert rc == 0, both
        assert here.exists() is only_lists
        # A delete of named paths reads the roots with no look at stale ones.
        assert "--delete" in command or not link.is_symlink()


def test_the_suite_does_not_ignore_liveness() -> None:
    """Else the paths would go for another reason."""
    assert not in_nix_test()


def test_a_store_that_another_process_collects_takes_no_permission_to_delete() -> None:
    with pytest.raises(ValueError, match="gc_elsewhere"):
        make_test_spec(gc_elsewhere=True, gc_allow_execute=True)
