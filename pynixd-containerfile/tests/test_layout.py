from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest

from pynixd_containerfile.layout import REF_NAME, LayoutError, manifest_digest, normalise, read_index, tagged_index

if TYPE_CHECKING:
    from pathlib import Path

DIGEST = "sha256:" + "ab" * 32


def _index(*digests: str, **annotations: str) -> dict[str, Any]:
    return {
        "schemaVersion": 2,
        "manifests": [
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": d,
                "size": 1,
                "annotations": annotations,
            }
            for d in digests
        ],
    }


def _layout(at: Path, index: dict[str, Any]) -> Path:
    (at / "blobs" / "sha256").mkdir(parents=True)
    (at / "blobs" / "sha256" / ("ab" * 32)).write_text("{}")
    (at / "oci-layout").write_text('{"imageLayoutVersion": "1.0.0"}')
    (at / "index.json").write_text(json.dumps(index))
    return at


def test_the_one_manifest_is_named_with_the_tag_and_keeps_its_annotations() -> None:
    tagged = tagged_index(_index(DIGEST, **{"org.opencontainers.image.created": "x", REF_NAME: "old"}), "v1")

    assert tagged["manifests"][0]["annotations"] == {"org.opencontainers.image.created": "x", REF_NAME: "v1"}
    assert manifest_digest(tagged) == DIGEST


@pytest.mark.parametrize("digests", [(), (DIGEST, DIGEST)])
def test_an_index_of_other_than_one_manifest_is_refused(digests: tuple[str, ...]) -> None:
    with pytest.raises(LayoutError, match="names one manifest"):
        manifest_digest(_index(*digests))


def test_normalise_drops_an_empty_work_directory_and_names_the_image(tmp_path: Path) -> None:
    layout = _layout(tmp_path / "out", _index(DIGEST))
    (layout / "ingest").mkdir()

    normalise(layout, "latest")

    assert sorted(p.name for p in layout.iterdir()) == ["blobs", "index.json", "oci-layout"]
    assert read_index(layout)["manifests"][0]["annotations"][REF_NAME] == "latest"


def test_normalise_refuses_what_is_not_part_of_a_layout(tmp_path: Path) -> None:
    layout = _layout(tmp_path / "out", _index(DIGEST))
    (layout / "stray").write_text("x")

    with pytest.raises(LayoutError, match="holds stray"):
        normalise(layout, "latest")


def test_normalise_refuses_an_index_whose_manifest_is_absent(tmp_path: Path) -> None:
    layout = _layout(tmp_path / "out", _index("sha256:" + "cd" * 32))

    with pytest.raises(LayoutError, match="which it does not hold"):
        normalise(layout, "latest")


def test_a_directory_without_the_layout_marker_is_refused(tmp_path: Path) -> None:
    with pytest.raises(LayoutError, match="has no oci-layout file"):
        read_index(tmp_path)
