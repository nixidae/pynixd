"""A rule names the saved tree of a build (``docs/design/named-trees.md``), with the real workers and an S3 server in this process."""

from __future__ import annotations

import os
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import anyio
import msgspec
import pytest
from aiohttp import web

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.store_path import StorePath
from pynixd_store.builder import tree_bucket
from pynixd_store.builder.impure_cache import ImpureCachePlugin, caches, delete_cache
from pynixd_store.builder.plugin import SHARED_TREE, PluginBuild, SavedTree
from pynixd_store.builder.tree_bucket import Head, Mark, read_mark, tree_directory
from tests._conftest.tree_machine import KEY, machine_at, tree_bucket_server

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable
    from pathlib import Path

    from tests._conftest.signed_bucket import SignedBucket
    from tests._conftest.tree_machine import Machine

pytestmark = pytest.mark.skipif(os.uname().sysname != "Linux", reason="the workers live in Linux namespaces")

PHONE = SavedTree("phone")
OTHER = SavedTree("other")
FROM_OTHER = SavedTree("phone", seed="other")
CLEAN = SavedTree("clean", empty=True)
RENEW = SavedTree(empty=True)
PLACE = f"pool/trees/x86_64-linux/{KEY}"


@pytest.fixture
async def bucket(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncIterator[SignedBucket]:
    async with tree_bucket_server(monkeypatch, tmp_path) as server:
        yield server


async def _save(machine: Machine, text: str, names: SavedTree = SHARED_TREE) -> None:
    async with machine.build(names=names) as tree:
        (tree / "f").write_text(text)


async def _failed(machine: Machine, names: SavedTree = SHARED_TREE, *, writes: str | None = None) -> str | None:
    """A build that fails: from which tree it started."""
    async with machine.build(passed=False, names=names) as tree:
        text = _text(tree)
        if writes is not None:
            (tree / "f").write_text(writes)
    return text


def _text(tree: Path) -> str | None:
    return (tree / "f").read_text() if (tree / "f").exists() else None


def _head(name: str) -> str:
    return f"{PLACE}/head.json" if name == "main" else f"{PLACE}/named/{name}/head.json"


def _generations(bucket: SignedBucket) -> dict[str, str]:
    """What each name has in the bucket."""
    found = {}
    for name in ("main", "phone", "other", "clean"):
        if (content := bucket.objects.get(_head(name))) is not None:
            found[name] = msgspec.json.decode(content, type=Head).generation
    return found


async def _there(tmp_path: Path, bucket: SignedBucket, *names: str) -> None:
    """The bucket has a tree of each of *names*, with the name in it."""
    # `main` first: the first tree of a key is saved as `main`.
    maker = machine_at(tmp_path, "maker", bucket.endpoint)
    await _save(maker, "main")
    for name in names:
        await _save(maker, name, SavedTree(name))
    if "main" not in names:
        for key in [key for key in bucket.objects if key.startswith(f"{PLACE}/") and "/named/" not in key]:
            del bucket.objects[key]
    assert set(_generations(bucket)) == set(names), "the control"


@pytest.mark.parametrize(
    ("there", "names", "starts", "saves"),
    [
        (["main", "phone"], SHARED_TREE, "main", "main"),
        (["main"], PHONE, "main", "phone"),
        (["main", "phone"], PHONE, "phone", "phone"),
        (["phone"], PHONE, "phone", "phone"),
        (["main", "other"], FROM_OTHER, "other", "phone"),
        (["other"], FROM_OTHER, "other", "phone"),
        (["main"], FROM_OTHER, "main", "phone"),
        (["main"], CLEAN, None, "clean"),
        ([], CLEAN, None, "clean"),
        (["main"], RENEW, None, "main"),
        (["main", "phone"], SavedTree("phone", empty=True), None, "phone"),
        ([], PHONE, None, "main"),
        ([], FROM_OTHER, None, "main"),
        (["other"], PHONE, None, "main"),
    ],
)
async def test_where_a_build_starts_and_where_its_tree_goes(
    tmp_path: Path, bucket: SignedBucket, there: list[str], names: SavedTree, starts: str | None, saves: str
) -> None:
    if there:
        await _there(tmp_path, bucket, *there)
    before = _generations(bucket)
    machine = machine_at(tmp_path, "one", bucket.endpoint)
    async with machine.build(names=names) as tree:
        assert _text(tree) == starts
        (tree / "f").write_text("new")
    after = _generations(bucket)
    assert {name for name in after if after[name] != before.get(name)} == {saves}
    assert before.keys() <= after.keys()
    assert await _failed(machine_at(tmp_path, "two", bucket.endpoint), SavedTree(saves)) == "new"


async def test_the_first_tree_of_all_is_for_all(tmp_path: Path, bucket: SignedBucket) -> None:
    one, two = (machine_at(tmp_path, name, bucket.endpoint) for name in ("one", "two"))
    await _save(one, "first", PHONE)
    assert "as the tree 'k', which all names start from" in one.said[-1]
    assert await _failed(two, OTHER) == "first"
    assert "restore of the tree 'other' of 'k': the bucket has none" in two.said[0]
    await _save(one, "second", PHONE)
    assert set(_generations(bucket)) == {"main", "phone"}
    assert await _failed(two) == "first"


async def test_a_main_that_came_while_the_first_build_ran_stays(tmp_path: Path, bucket: SignedBucket) -> None:
    one, two = (machine_at(tmp_path, name, bucket.endpoint) for name in ("one", "two"))
    async with one.build(names=PHONE) as tree:
        (tree / "f").write_text("of one")
        await _save(two, "of two")
        before = _generations(bucket)
    after = _generations(bucket)
    assert set(after) == {"main", "phone"}
    assert after["main"] == before["main"]
    assert await _failed(two) == "of two"


async def test_a_bucket_that_does_not_say_whether_there_is_a_main_gets_no_main(
    tmp_path: Path, bucket: SignedBucket
) -> None:
    one = machine_at(tmp_path, "one", bucket.endpoint)
    async with one.build(names=PHONE) as tree:
        (tree / "f").write_text("x")
        bucket.instead = lambda _method, key: web.Response(status=503) if key == _head("main") else None
    assert set(_generations(bucket)) == {"phone"}


@pytest.mark.parametrize("names", [SHARED_TREE, PHONE, FROM_OTHER])
@pytest.mark.parametrize("marked", [True, False])
async def test_a_bucket_that_fails_costs_no_tree_that_is_here(
    tmp_path: Path, bucket: SignedBucket, names: SavedTree, marked: bool
) -> None:
    """Also in the pause after the failure."""
    one, two = (machine_at(tmp_path, name, bucket.endpoint) for name in ("one", "two"))
    await _there(tmp_path, bucket, "main", "other")
    await _save(one, "here", names)
    await _save(two, "newer", names)
    if not marked:
        (one.root / tree_directory(KEY, names.to) / "tree.json").unlink()
    bucket.instead = lambda _method, _key: web.Response(status=503)
    assert await _failed(one, names) == "here"
    assert await _failed(one, names) == "here"
    assert "left out, as it failed before" in one.said[-1]
    bucket.instead = lambda _method, _key: None
    one.trees._quiet_until.clear()  # noqa: SLF001 -- ten minutes later
    assert await _failed(one, names) == "newer"


async def test_an_empty_start_does_not_wait_for_a_bucket_that_is_silent(
    tmp_path: Path, bucket: SignedBucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tree_bucket, "HEAD_SECONDS", 0.5)
    one = machine_at(tmp_path, "one", bucket.endpoint)
    await _save(one, "suspect")
    bucket.instead = lambda _method, _key: anyio.sleep_forever()
    with anyio.fail_after(10):
        assert await _failed(one, RENEW) is None
    assert not one.trees._quiet_until, "the next build asks for its tree"  # noqa: SLF001 -- the pauses


async def test_a_name_that_fails_costs_the_other_names_nothing(tmp_path: Path, bucket: SignedBucket) -> None:
    await _there(tmp_path, bucket, "main", "phone")
    one = machine_at(tmp_path, "one", bucket.endpoint)
    bucket.instead = lambda _method, key: web.Response(status=503) if key == _head("phone") else None
    assert await _failed(one, PHONE) == "main", "nothing of the name is here"
    assert await _failed(one, OTHER) == "main"
    assert "left out" not in one.said[-1]


async def test_a_pack_that_cannot_be_read_leaves_the_tree_here_in_place(tmp_path: Path, bucket: SignedBucket) -> None:
    one, two, three = (machine_at(tmp_path, name, bucket.endpoint) for name in ("one", "two", "three"))
    await _there(tmp_path, bucket, "main")
    await _save(one, "here", PHONE)
    await _save(two, "newer", PHONE)
    bucket.objects[f"{PLACE}/named/phone/{_generations(bucket)['phone']}/0001"] = b"no zstd"
    assert await _failed(one, PHONE) == "here"
    assert await _failed(three, PHONE) == "main"


@pytest.mark.parametrize("names", [SHARED_TREE, PHONE, FROM_OTHER, CLEAN, RENEW])
async def test_a_build_that_starts_again_for_lack_of_memory_keeps_its_tree(
    tmp_path: Path, bucket: SignedBucket, names: SavedTree
) -> None:
    """``test_fewer_cores_after_oom_here.py`` has the loop, which leaves out ``empty`` the second time."""
    await _there(tmp_path, bucket, "main", "other")
    before = _generations(bucket)
    one = machine_at(tmp_path, "one", bucket.endpoint)
    await _failed(one, names, writes="nearly done")
    async with one.build(names=replace(names, empty=False)) as tree:
        assert _text(tree) == "nearly done"
    after = _generations(bucket)
    assert {name for name in after if after[name] != before.get(name)} == {names.to}


async def test_two_names_on_one_machine_at_once(tmp_path: Path, bucket: SignedBucket) -> None:
    await _there(tmp_path, bucket, "main")
    one = machine_at(tmp_path, "one", bucket.endpoint)
    with anyio.fail_after(30):
        async with one.build() as main, one.build(names=PHONE) as phone:
            assert main != phone
            (main / "f").write_text("of main")
            (phone / "f").write_text("of phone")
    for _ in range(2):
        assert await _failed(one) == "of main"
        assert await _failed(one, PHONE) == "of phone"
    assert "the one on this machine is the bucket's" in one.said[-1], "no restore"


@pytest.mark.parametrize("names", [PHONE, FROM_OTHER])
async def test_a_pass_that_is_not_saved_is_kept(tmp_path: Path, bucket: SignedBucket, names: SavedTree) -> None:
    one, two = (machine_at(tmp_path, name, bucket.endpoint) for name in ("one", "two"))
    await _there(tmp_path, bucket, "main")
    bucket.instead = lambda method, _key: web.Response(status=503) if method == "PUT" else None
    await _save(one, "only here", names)
    bucket.instead = lambda _method, _key: None
    for tree in (SHARED_TREE, names):
        await _save(two, "of two", tree)
    assert await _failed(one, names) == "only here"


async def test_a_failed_build_goes_on_with_its_own_tree_when_main_moves(tmp_path: Path, bucket: SignedBucket) -> None:
    one, two = (machine_at(tmp_path, name, bucket.endpoint) for name in ("one", "two"))
    await _there(tmp_path, bucket, "main")
    assert await _failed(one, PHONE, writes="half") == "main"
    await _save(two, "moved")
    assert await _failed(one, PHONE) == "half"
    await _save(two, "phone of two", PHONE)
    assert await _failed(one, PHONE) == "phone of two", "a pass of the same name is better than half a tree"


@pytest.mark.parametrize(("names", "then"), [(RENEW, SHARED_TREE), (SavedTree("phone", empty=True), PHONE)])
async def test_a_clean_build_that_failed_does_not_give_the_old_tree_back(
    tmp_path: Path, bucket: SignedBucket, names: SavedTree, then: SavedTree
) -> None:
    await _there(tmp_path, bucket, "main", "phone")
    one = machine_at(tmp_path, "one", bucket.endpoint)
    assert await _failed(one, then) is not None, "the suspect tree is here too"
    assert await _failed(one, names, writes="clean") is None
    assert await _failed(one, then) == "clean"
    assert await _failed(one, names) is None, "the same rule again starts from nothing again"


async def _cancelled(machine: Machine, names: SavedTree) -> None:
    with anyio.CancelScope() as scope:
        async with machine.build(names=names) as tree:
            (tree / "f").write_text("a second")
            scope.cancel()
            await anyio.lowlevel.checkpoint()
    assert scope.cancelled_caught


@pytest.mark.parametrize("fails", [False, True])
async def test_a_clean_build_that_was_cancelled_does_not_stand_before_a_whole_tree(
    tmp_path: Path, bucket: SignedBucket, fails: bool
) -> None:
    await _there(tmp_path, bucket, "main", "phone")
    one = machine_at(tmp_path, "one", bucket.endpoint)
    await _cancelled(one, SavedTree("phone", empty=True))
    if fails:
        bucket.instead = lambda _method, key: web.Response(status=503) if "/named/phone/" in key else None
    assert await _failed(one, PHONE) == ("main" if fails else "phone")


@pytest.mark.parametrize("end", ["cancelled", "no sandbox"])
async def test_a_clean_build_that_did_nothing_leaves_a_tree_that_only_this_machine_has(
    tmp_path: Path, bucket: SignedBucket, end: str
) -> None:
    await _there(tmp_path, bucket, "main")
    one = machine_at(tmp_path, "one", bucket.endpoint)
    bucket.instead = lambda method, _key: web.Response(status=503) if method == "PUT" else None
    await _save(one, "only here")
    bucket.instead = lambda _method, _key: None
    if end == "cancelled":
        await _cancelled(one, RENEW)
    else:
        async with one.build(names=RENEW, passed=False) as tree:
            assert list(tree.iterdir()) == []
    assert await _failed(one) == "only here"


async def test_a_clean_build_whose_client_left_as_it_passed_is_kept(
    tmp_path: Path, bucket: SignedBucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _there(tmp_path, bucket, "main")
    one = machine_at(tmp_path, "one", bucket.endpoint)
    save = one.trees.save
    with anyio.CancelScope() as scope:

        async def late(*args: Any) -> None:
            scope.cancel()
            await save(*args)

        monkeypatch.setattr(tree_bucket.TreeBucket, "save", lambda _self, *args: late(*args))
        await _save(one, "clean", RENEW)
    assert scope.cancelled_caught
    monkeypatch.undo()
    mark = read_mark(one.here)
    assert mark is not None
    assert mark.unsaved
    assert (one.tree / "f").read_text() == "clean"


async def test_a_name_that_is_slow_does_not_pause_the_next_one(
    tmp_path: Path, bucket: SignedBucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _there(tmp_path, bucket, "main", "phone")
    monkeypatch.setattr(tree_bucket, "LIMIT_SECONDS", 2.0)

    def instead(_method: str, key: str) -> Awaitable[None] | web.StreamResponse | None:
        if key in {_head("phone"), _head("main")}:
            return anyio.sleep(1.5)
        return web.Response(status=403) if "/named/phone/" in key else None

    bucket.instead = instead
    one = machine_at(tmp_path, "one", bucket.endpoint)
    assert await _failed(one, PHONE) is None
    paused = set(one.trees._quiet_until)  # noqa: SLF001 -- the pauses
    assert paused == {("restore", "k@phone")}
    bucket.instead = lambda _method, _key: None
    assert await _failed(one) == "main"


async def test_two_systems_do_not_share_a_tree_that_has_no_generation(tmp_path: Path, bucket: SignedBucket) -> None:
    one = machine_at(tmp_path, "one", bucket.endpoint)
    one.system = "i686-linux"
    await _save(one, "main of i686")
    one.system = "x86_64-linux"
    await _save(one, "main of x86_64")
    assert await _failed(one, PHONE, writes="half of x86_64") == "main of x86_64"
    one.system = "i686-linux"
    assert await _failed(one, PHONE) == "main of i686"


async def test_a_full_disk_at_the_mark_of_a_clean_build_fails_nothing(
    tmp_path: Path, bucket: SignedBucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[object] = []

    def full(*mark: object) -> None:
        asked.append(mark)
        raise OSError("No space left on device")

    one = machine_at(tmp_path, "one", bucket.endpoint)
    monkeypatch.setattr(tree_bucket, "write_mark", full)
    assert await _failed(one, CLEAN, writes="x") is None
    assert asked, "the control"


async def test_the_limit_is_for_all_names_together(
    tmp_path: Path, bucket: SignedBucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _there(tmp_path, bucket, "main", "other")
    monkeypatch.setattr(tree_bucket, "LIMIT_SECONDS", 1.0)
    bucket.instead = lambda method, _key: anyio.sleep_forever() if method == "GET" else None
    one = machine_at(tmp_path, "one", bucket.endpoint)
    with anyio.fail_after(8):
        async with one.build(passed=False, names=FROM_OTHER):
            pass
    assert len(one.said) == 1
    paused = set(one.trees._quiet_until)  # noqa: SLF001 -- the pauses
    assert paused == {("restore", "k@phone")}, "nobody asked for the others, so they did not fail"


async def test_the_mark_has_the_fields_that_an_older_pynixd_reads(tmp_path: Path, bucket: SignedBucket) -> None:
    one = machine_at(tmp_path, "one", bucket.endpoint)
    await _save(one, "x")
    mark = msgspec.json.decode((one.here / "tree.json").read_bytes())
    assert mark == {"generation": _generations(bucket)["main"], "unsaved": False, "system": one.system}
    await _save(one, "y", PHONE)
    assert read_mark(one.root / "k@phone") == Mark(_generations(bucket)["phone"], system=one.system)
    old = {"generation": _generations(bucket)["phone"], "unsaved": False}
    (one.root / "k@phone/tree.json").write_bytes(msgspec.json.encode(old))
    assert await _failed(one, PHONE) == "y"
    assert "the one on this machine is the bucket's" in one.said[-1]


# ── The disk ──────────────────────────────────────────────────────


def test_the_collector_knows_the_trees_with_names(tmp_path: Path) -> None:
    for name in ("k", "k@phone", ".filling-k@phone-0a1b2c3d", ".deleting-0a", "k@", "@phone", "k@a@b"):
        (tmp_path / name / "tree").mkdir(parents=True)
    pieces = {piece.name: piece.garbage for piece in caches(tmp_path)}
    assert pieces == {"k": False, "k@phone": False, ".filling-k@phone-0a1b2c3d": True, ".deleting-0a": True}
    for name in pieces:
        assert delete_cache(tmp_path, name) is not None
    assert sorted(path.name for path in tmp_path.iterdir() if path.is_dir()) == ["@phone", "k@", "k@a@b"]


@pytest.mark.parametrize("name", ["k@", "@phone", "k@..", "k@../x", "k@a/b", "../x"])
def test_the_collector_deletes_nothing_else(tmp_path: Path, name: str) -> None:
    with pytest.raises(ValueError, match="names no cache"):
        delete_cache(tmp_path, name)


# ── The names ─────────────────────────────────────────────────────


@pytest.mark.parametrize("name", ["", "a" * 65, "..", ".a", "-a", "a/b", "a@b", "a b", "a\n", "é"])
def test_what_is_no_name(name: str) -> None:
    with pytest.raises(ValueError, match="1 to 64 letters"):
        SavedTree(name)
    with pytest.raises(ValueError, match="1 to 64 letters"):
        SavedTree(seed=name)


@pytest.mark.parametrize("name", ["a", "0", "a" * 64, "feature-x", "2026-12-31", "a.b_c-d"])
def test_what_is_a_name(name: str) -> None:
    assert SavedTree(name).to == name


def test_a_machine_with_no_bucket_refuses_a_name(tmp_path: Path) -> None:
    drv = BasicDerivation(outputs={}, input_srcs=set(), platform="x", builder="x", args=[], env={"impureCacheKey": KEY})
    path = StorePath(f"/nix/store/{'0' * 32}-x.drv")
    plugin = ImpureCachePlugin(tmp_path)
    assert plugin.refusal(PluginBuild(path, drv, None, on_host=True)) is None
    said = plugin.refusal(PluginBuild(path, drv, None, on_host=True, tree=PHONE))
    assert said == "a rule gives the build the tree 'phone', and 'impure-cache' has no bucket on this machine"


def test_the_words() -> None:
    assert PHONE.words() == "the tree 'phone'"
    assert CLEAN.words() == "the tree 'clean', from nothing"
    assert FROM_OTHER.words() == "the tree 'phone', at first from 'other'"
