"""A bucket store over a seed: a read that names a seed path takes it in, and only such a read. nixidae/nixidae#1922.

sg1, 2026-12-14: central moved from a disk store to a bucket, and nodes, which only query central, could not mount
a path that only the old store held. `docs/design/store-seed.md`.
"""

from __future__ import annotations

import json
from pathlib import Path

from nix_daemon_protocol.is_valid_path import IsValidPathRequest
from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsRequest
from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartRequest
from nix_daemon_protocol.query_path_info import QueryPathInfoRequest
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.store_path import StorePath
from tests._conftest.nix_config import for_test_store
from tests.functional.test_bucket_store_serves import CA, CA_FEATURES, LEAF, _bucket, _nix

# A path with a reference: its closure is two paths.
TOP = (
    f'let leaf = {LEAF}; in derivation {{ name = "seed-top"; system = builtins.currentSystem; '
    'builder = "/bin/sh"; args = [ "-c" "echo ${leaf} > $out" ]; }'
)


async def _old_store(tmp_path: Path) -> tuple[str, str, str]:
    """The old store's URL, a path in it, and that path's one reference."""
    old = f"local?root={tmp_path / 'old'}"
    top = await _nix("build", "--store", old, "--impure", "--no-link", "--print-out-paths", "--expr", TOP)
    leaf = await _nix("build", "--store", old, "--impure", "--no-link", "--print-out-paths", "--expr", LEAF)
    return old, top, leaf


async def test_a_query_takes_a_seed_path_in_with_its_closure(tmp_path: Path) -> None:
    """QueryPathInfo, the one op a node's substituter sends, answers a path only the seed held, and the path and
    its reference are the bucket's own from then on."""
    old, top, leaf = await _old_store(tmp_path)
    async with _bucket(tmp_path, seed=old) as bucket:
        before = await bucket.call(QueryAllValidPathsRequest())
        info = await bucket.call(QueryPathInfoRequest(path=StorePath(path=top)))
        after = await bucket.call(QueryAllValidPathsRequest())
        narinfos = (bucket.narinfo(top).is_file(), bucket.narinfo(leaf).is_file())
        copied = tmp_path / "copied"
        await _nix("copy", "--no-check-sigs", "--from", bucket.ssh_ng(), "--to", f"local?root={copied}", top)
    assert before.paths == set(), before  # type: ignore[attr-defined]  # a response
    assert info.valid, info  # type: ignore[attr-defined]  # a response
    assert {str(path) for path in after.paths} == {top, leaf}, after  # type: ignore[attr-defined]  # a response
    assert narinfos == (True, True)
    assert leaf in (copied / top.removeprefix("/")).read_text()  # noqa: ASYNC240 -- test check
    assert not any((tmp_path / "central" / "nix" / "store").glob("*-*"))


async def test_each_read_that_names_a_path_asks_the_seed(tmp_path: Path) -> None:
    """IsValidPath, QueryValidPaths and QueryPathFromHashPart take in what the seed holds; a path in neither store
    stays invalid."""
    old, top, leaf = await _old_store(tmp_path)
    absent = StorePath(path=f"{Path(top).parent}/{'0' * 32}-absent")
    async with _bucket(tmp_path, seed=old) as bucket:
        valid = await bucket.call(IsValidPathRequest(path=StorePath(path=leaf)))
        missing = await bucket.call(IsValidPathRequest(path=absent))
        paths = await bucket.call(QueryValidPathsRequest(paths={StorePath(path=top), absent}, substitute=0))
    (tmp_path / "second").mkdir()  # noqa: ASYNC240 -- test setup
    async with _bucket(tmp_path / "second", seed=old) as bucket:
        found = await bucket.call(QueryPathFromHashPartRequest(path=StorePath(path=top).hash_part()))
        holds = await _nix("path-info", "--store", bucket.uri, top)
    assert (valid.valid, missing.valid) == (True, False)  # type: ignore[attr-defined]  # responses
    assert {str(path) for path in paths.paths} == {top}, paths  # type: ignore[attr-defined]  # a response
    assert str(found.value) == top, found  # type: ignore[attr-defined]  # a response
    assert holds == top


async def test_a_realisation_query_takes_the_seed_s_realisation_in(tmp_path: Path) -> None:
    """QueryRealisation of a floating output only the seed built answers the seed's realisation, and its output
    path and the realisation are the bucket's own from then on. Without it, every such output builds again (sg1,
    2026-12-14: 433 builds in one deploy). nixidae/nixidae#1925."""
    config = for_test_store(substituters=(), experimental_features=("ca-derivations",))
    config.sandbox = "false"
    old = f"local?root={tmp_path / 'old'}"
    expr = tmp_path / "ca.nix"
    expr.write_text(CA)  # noqa: ASYNC240 -- test setup
    build = ("--option", "sandbox", "false", *CA_FEATURES)
    out = await _nix("build", "--store", old, *build, "--no-link", "--print-out-paths", "--file", expr)
    async with _bucket(tmp_path, nix_config=config, seed=old) as bucket:
        # The client sends its derivation before it asks: `realisation info` reads it in the store it asks.
        await _nix("copy", *CA_FEATURES, "--derivation", "--to", bucket.uri, "--from", old, "--file", expr)
        before = await bucket.call(QueryAllValidPathsRequest())
        info = json.loads(
            await _nix("realisation", "info", *CA_FEATURES, "--store", bucket.ssh_ng(), "--json", "--file", expr)
        )
        after = await bucket.call(QueryAllValidPathsRequest())
    traced = [entry["value"]["outPath"] for entry in info if "key" in entry]
    assert [path.endswith(Path(out).name) for path in traced] == [True], info
    assert out not in {str(path) for path in before.paths}, before  # type: ignore[attr-defined]  # a response
    assert out in {str(path) for path in after.paths}, after  # type: ignore[attr-defined]  # a response


async def test_an_add_of_a_seed_path_takes_the_client_s_bytes(tmp_path: Path) -> None:
    """The add asks only the store's own catalog: a client's copy of a path the seed holds is an ordinary add."""
    old, _top, leaf = await _old_store(tmp_path)
    async with _bucket(tmp_path, seed=old) as bucket:
        await _nix("copy", "--no-check-sigs", "--from", old, "--to", bucket.uri, leaf)
        valid = await bucket.call(QueryAllValidPathsRequest())
    assert {str(path) for path in valid.paths} == {leaf}, valid  # type: ignore[attr-defined]  # a response
