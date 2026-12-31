"""The tree of an ``impure-cache`` build on its real mount, for a user of a build group (``docs/design/impure-cache.md``)."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from pynixd.config import ImpureCacheBucketSpec, ImpureCachePluginSpec
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.serde import BuildResultStatus
from pynixd.store.probe import probe_request
from pynixd.terms import Terms
from pynixd.tree_objects import S3Trees
from pynixd_store.builder.plugin import PluginBuild, SavedTree
from pynixd_store.builder.tree_bucket import Programs, TreeBucket
from tests._conftest.client_options import set_options
from tests._conftest.helpers import rmtree_robust
from tests._conftest.reference_daemon import Side, serve
from tests._conftest.signed_bucket import signed_bucket
from tests.conftest import make_test_spec
from tests.functional._delta import client
from tests.root._own import ROOT

if TYPE_CHECKING:
    from pathlib import Path

HERE = ROOT / "impure-cache"

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="root makes the mount")


async def test_a_build_makes_a_file_and_the_next_one_changes_it(tmp_path: Path) -> None:
    """The number of a build user is not that of its group, and the kernel makes a file only when the mount maps both."""
    rmtree_robust(HERE)
    plugin = ImpureCachePluginSpec(kind="impure-cache", cache_root=HERE / "caches")
    spec = make_test_spec(store_path=HERE / "store", derivation_plugins=[plugin])
    async with serve(Side.pynixd, spec, tmp_path / "s"), client(tmp_path / "s", HERE / "store") as peer:
        for name, script in (("first", "echo one > $T/new"), ("second", "read x < $T/new && echo $x-two > $T/new")):
            script = script.replace("$T", "$PYNIXD_IMPURE_CACHE") + " && echo done > $out"
            asked = probe_request(
                name, os.uname().machine + "-linux", "impure-cache", ["-c", script], {"impureCacheKey": "key"}
            )
            async with peer.build_conn() as conn:
                answer = await conn.call(asked, options=set_options(max_build_jobs=1))
            assert answer.result.status == BuildResultStatus.BUILT, answer.result.error_msg
    made = HERE / "caches/key/tree/new"
    assert made.read_text() == "one-two\n"
    assert (made.stat().st_uid, made.stat().st_gid) == (0, 0)


async def test_the_tree_of_a_build_user_goes_through_a_bucket(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A second machine has a store and a cache of its own. Its build changes a file that a build of the first one made."""
    rmtree_robust(HERE)
    async with signed_bucket(monkeypatch, tmp_path) as bucket:
        url = f"s3://cache/pool?region=us-east-1&endpoint={bucket.endpoint}"
        scripts = {
            "one": "echo one > $T/new && echo > $T/run",
            "two": "read x < $T/new && echo $x-two > $T/new && echo more > $T/run",
        }
        for name, script in scripts.items():
            script = script.replace("$T", "$PYNIXD_IMPURE_CACHE") + " && echo done > $out"
            plugin = ImpureCachePluginSpec(
                kind="impure-cache", cache_root=HERE / name / "caches", bucket=ImpureCacheBucketSpec(url=url)
            )
            spec = make_test_spec(store_path=HERE / name / "store", derivation_plugins=[plugin])
            asked = probe_request(
                name, os.uname().machine + "-linux", "impure-cache", ["-c", script], {"impureCacheKey": "key"}
            )
            socket = tmp_path / f"{name}.sock"
            async with serve(Side.pynixd, spec, socket), client(socket, HERE / name / "store") as peer:
                async with peer.build_conn() as conn:
                    answer = await conn.call(asked, options=set_options(max_build_jobs=1))
                assert answer.result.status == BuildResultStatus.BUILT, answer.result.error_msg
    made = HERE / "two/caches/key/tree/new"
    assert made.read_text() == "one-two\n"
    assert (made.stat().st_uid, made.stat().st_gid) == (0, 0)
    assert (HERE / "two/caches/key/tree/run").read_text() == "more\n"


async def test_a_name_from_a_rule_reaches_the_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Real builds, with the terms as a pynixd in front sends them. ``phone`` starts from ``main`` and does not change it."""
    rmtree_robust(HERE)
    async with signed_bucket(monkeypatch, tmp_path) as bucket:
        url = f"s3://cache/pool?region=us-east-1&endpoint={bucket.endpoint}"
        plugin = ImpureCachePluginSpec(
            kind="impure-cache", cache_root=HERE / "caches", bucket=ImpureCacheBucketSpec(url=url)
        )
        spec = make_test_spec(store_path=HERE / "store", derivation_plugins=[plugin])
        of_main, of_phone = (f'read x < $T/f && [ "$x" = {name} ]' for name in ("main", "phone"))
        builds = [
            ("first", None, "[ ! -e $T/f ] && echo main > $T/f"),
            ("second", SavedTree("phone"), f"{of_main} && echo phone > $T/f"),
            ("third", None, of_main),
            ("fourth", SavedTree("phone"), of_phone),
            ("fifth", SavedTree("clean", empty=True), "[ ! -e $T/f ]"),
        ]
        async with serve(Side.pynixd, spec, tmp_path / "s"), client(tmp_path / "s", HERE / "store") as peer:
            assert any(name.endswith(":pynixd-tree-names") for name in peer.features)
            for name, tree, script in builds:
                script = script.replace("$T", "$PYNIXD_IMPURE_CACHE") + " && echo done > $out"
                plain = probe_request(
                    name, os.uname().machine + "-linux", "", ["-c", script], {"impureCacheKey": "key"}
                )
                asked = BuildWithTermsRequest(
                    drv_path=plain.drv_path,
                    derivation=plain.derivation,
                    build_mode=plain.build_mode,
                    terms=Terms(plugins=("impure-cache",), tree=tree).to_text(),
                )
                async with peer.build_conn() as conn:
                    answer = await conn.call(asked, options=set_options(max_build_jobs=1))
                assert answer.result.status == BuildResultStatus.BUILT, (name, answer.result.error_msg)
        heads = {key.partition("/key/")[2] for key in bucket.objects if key.endswith("/head.json")}
    assert heads == {"head.json", "named/phone/head.json", "named/clean/head.json"}
    assert (HERE / "caches/key/tree/f").read_text() == "main\n"
    assert (HERE / "caches/key@phone/tree/f").read_text() == "phone\n"


async def test_the_files_of_each_id_keep_their_owner_in_the_bucket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ``uid-range`` build has 65536 ids, and each one has files of its own on the disk."""
    rmtree_robust(HERE)
    asked = probe_request("ids", "x86_64-linux", "impure-cache", [], {"impureCacheKey": "key"})
    build = PluginBuild(asked.drv_path, asked.derivation, None, on_host=True)
    owners = {"root": (0, 0), "first": (1, 5), "last": (65535, 65535)}
    tree = HERE / "one/key/tree"
    tree.mkdir(parents=True)
    (HERE / "two").mkdir()
    for name, (uid, gid) in owners.items():
        (tree / name).write_text(name)
        os.chown(tree / name, uid, gid)
        (tree / name).chmod(0o600)
    os.chown(tree, 7, 8)
    async with signed_bucket(monkeypatch, tmp_path) as bucket:
        trees = TreeBucket(S3Trees(f"s3://cache/pool?region=us-east-1&endpoint={bucket.endpoint}"), Programs.found())
        await trees.save(HERE / "one", "key", build)
        async with trees.restored(HERE / "two", "key", build):
            made = HERE / "two/key/tree"
            assert {p.name: (p.stat().st_uid, p.stat().st_gid) for p in made.iterdir()} == owners
            assert (made.stat().st_uid, made.stat().st_gid) == (7, 8)
