from __future__ import annotations

import json
import sys
from pathlib import Path

import anyio
import pytest

from pynixd_containerfile import buildah
from pynixd_containerfile.buildah_cache import (
    Ledger,
    Storage,
    StorageError,
    cache_hits,
    eviction_order,
    read_ledger,
    read_storage,
    sizes,
    stamp,
    used,
    write_ledger,
)
from pynixd_containerfile.engine import Workspace

A = "a" * 64

# Two builds on one base: `base` <- `step` <- `final`, and `base` <- `other`; `lone` shares no layer.
STORAGE = Storage(
    images={"base": "L0", "step": "L1", "final": "L2", "other": "L3", "lone": "L9"},
    parents={"L0": None, "L1": "L0", "L2": "L1", "L3": "L0", "L9": None},
)

FAKE_RMI = """\
import json, shutil, sys
from pathlib import Path

args = sys.argv[1:]
root = Path(args[args.index("--root") + 1])
assert args[-3:-1] == ["rmi", "--force"], args
images_json = root / "vfs-images" / "images.json"
layers_json = root / "vfs-layers" / "layers.json"
images = [i for i in json.loads(images_json.read_text()) if i["id"] != args[-1]]
gone = {i["layer"] for i in json.loads(images_json.read_text()) if i["id"] == args[-1]}
held = {i["layer"] for i in images}
layers = [l for l in json.loads(layers_json.read_text()) if l["id"] not in gone - held]
for layer in gone - held:
    shutil.rmtree(root / "vfs" / "dir" / layer)
images_json.write_text(json.dumps(images))
layers_json.write_text(json.dumps(layers))
"""


def test_the_cache_hit_lines_name_full_image_ids() -> None:
    lines = [f"--> Using cache {A}", "--> 6cf99627cc77", "STEP 2/4: COPY a /a", f"--> Using cache {A[:12]}"]

    assert cache_hits(lines) == {A}


def test_a_used_image_marks_every_image_under_it() -> None:
    assert used(STORAGE, ["final"]) == {"base", "step", "final"}
    assert used(STORAGE, ["other", "gone"]) == {"base", "other"}


def test_the_ledger_stamps_what_the_build_used_and_forgets_what_is_gone() -> None:
    ledger = {"base": 5.0, "step": 6.0, "gone": 7.0}

    stamped = stamp(ledger, STORAGE, {"base", "other"}, 100.0)

    assert stamped == {"base": 100.0, "step": 6.0, "final": 0.0, "other": 100.0, "lone": 0.0}


def test_the_least_recently_used_image_goes_first_and_a_child_before_its_parent() -> None:
    ledger = {"base": 9.0, "step": 9.0, "final": 9.0, "other": 3.0, "lone": 1.0}

    assert eviction_order(ledger, STORAGE) == ["lone", "other", "final", "step", "base"]


def test_a_ledger_that_is_not_one_starts_empty(tmp_path: Path) -> None:
    path = tmp_path / "ledger.json"
    assert read_ledger(path) == Ledger()
    path.write_text("not json")
    assert read_ledger(path) == Ledger()
    path.write_text(json.dumps({"version": 1, "images": {"x": 1}}))
    assert read_ledger(path) == Ledger()

    write_ledger(path, Ledger({"x": 1.5}, {"L0": 4096}))

    assert read_ledger(path) == Ledger({"x": 1.5}, {"L0": 4096})


def _store(root: Path, images: dict[str, tuple[str, str | None, int]]) -> None:
    """A `vfs` store at *root*: image id to its top layer, the layer's parent, and its bytes."""
    (root / "vfs-images").mkdir(parents=True)
    (root / "vfs-layers").mkdir(parents=True)
    records = [{"id": image, "layer": layer} for image, (layer, _parent, _size) in images.items()]
    layers = [{"id": layer, **({"parent": parent} if parent else {})} for layer, parent, _ in images.values()]
    (root / "vfs-images" / "images.json").write_text(json.dumps(records))
    (root / "vfs-layers" / "layers.json").write_text(json.dumps(layers))
    for layer, _parent, size in images.values():
        (root / "vfs" / "dir" / layer).mkdir(parents=True)
        (root / "vfs" / "dir" / layer / "file").write_bytes(b"x" * size)


def test_the_storage_reads_as_buildah_wrote_it(tmp_path: Path) -> None:
    _store(tmp_path, {"old": ("L0", None, 8192), "new": ("L1", "L0", 4096)})

    storage = read_storage(tmp_path)

    assert storage == Storage(images={"old": "L0", "new": "L1"}, parents={"L0": None, "L1": "L0"})
    assert read_storage(tmp_path / "empty") == Storage()


@pytest.mark.parametrize("text", ["not json", '{"id": "x"}', '[{"layer": "L0"}]', '[{"id": 7}]'])
def test_a_storage_record_that_is_not_one_raises_one_error(tmp_path: Path, text: str) -> None:
    (tmp_path / "vfs-images").mkdir()
    (tmp_path / "vfs-images" / "images.json").write_text(text)

    with pytest.raises(StorageError):
        read_storage(tmp_path)


def test_a_layer_is_measured_once_and_then_read_from_the_ledger(tmp_path: Path) -> None:
    _store(tmp_path, {"old": ("L0", None, 8192), "new": ("L1", "L0", 4096)})

    measured = sizes(tmp_path, Ledger(layers={"L0": 7}), ["L0", "L1", "L5"])

    assert measured["L0"] == 7, "a committed layer does not change, so the ledger's size stands"
    assert measured["L1"] >= 4096
    assert measured["L5"] == 0


def _workspace(tmp_path: Path, cap: int) -> Workspace:
    return Workspace(root=tmp_path / "ws", cache=tmp_path / "cache", env={}, cache_max_bytes=cap)


def test_the_prune_deletes_the_least_recently_used_image_until_the_cache_fits(tmp_path: Path) -> None:
    fake = tmp_path / "buildah"
    fake.write_text(f"#!{sys.executable}\n{FAKE_RMI}")
    fake.chmod(0o755)
    workspace = _workspace(tmp_path, 1 << 20)
    root = buildah.storage_path(workspace)
    big = 1 << 20
    _store(root, {"old": ("L0", None, big), "kept": ("L1", None, big), "new": ("L2", None, 16)})
    write_ledger(buildah.ledger_path(workspace), Ledger({"old": 1.0, "kept": 2.0}))
    base = buildah.global_args(fake, workspace)

    anyio.run(buildah._prune, base, workspace, {"old", "kept"}, set())

    assert set(read_storage(root).images) == {"new"}
    ledger = read_ledger(buildah.ledger_path(workspace))
    assert set(ledger.images) == {"new"}
    assert set(ledger.layers) == {"L2"}


def test_a_cache_under_its_cap_keeps_every_image(tmp_path: Path) -> None:
    workspace = _workspace(tmp_path, 1 << 30)
    root = buildah.storage_path(workspace)
    _store(root, {"old": ("L0", None, 4096)})

    anyio.run(buildah._prune, ["/nonexistent/buildah"], workspace, set(), {"old"})

    assert set(read_storage(root).images) == {"old"}
    assert read_ledger(buildah.ledger_path(workspace)).images["old"] > 0


def test_a_cache_with_records_it_cannot_read_stays_as_it_is(tmp_path: Path) -> None:
    """The prune runs in the build's `finally`: an error there would fail a build that succeeded."""
    workspace = _workspace(tmp_path, 1)
    root = buildah.storage_path(workspace)
    _store(root, {"old": ("L0", None, 4096)})
    (root / "vfs-images" / "images.json").write_text("{")

    anyio.run(buildah._prune, ["/nonexistent/buildah"], workspace, set(), set())

    assert (root / "vfs" / "dir" / "L0" / "file").exists()
