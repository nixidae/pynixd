"""The OCI image layout every engine writes to `$out`, made the same whichever engine wrote it.

The contract of the output: `oci-layout`, `blobs/<algorithm>/<digest>`, and an `index.json` with exactly one
manifest, whose `org.opencontainers.image.ref.name` is the request's tag. `skopeo copy oci:$out:<tag> ...`
and BuildKit's `oci-layout://` read it as it is.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from pathlib import Path

REF_NAME: Final = "org.opencontainers.image.ref.name"
LAYOUT_VERSION: Final = "1.0.0"


class LayoutError(ValueError):
    """A directory is not the OCI layout the contract names."""


def manifest_digest(index: dict[str, Any]) -> str:
    """The digest of the one manifest an OCI index names. JSON of the OCI spec: `Any` is its shape."""
    manifests = index.get("manifests")
    if not isinstance(manifests, list) or len(manifests) != 1:
        raise LayoutError(f"an image's index names one manifest, not {len(manifests or [])}")
    digest = manifests[0].get("digest")
    if not isinstance(digest, str) or ":" not in digest:
        raise LayoutError(f"the manifest's digest is {digest!r}")
    return digest


def tagged_index(index: dict[str, Any], tag: str) -> dict[str, Any]:
    """*index* with its one manifest named *tag*; every other annotation stays."""
    manifest_digest(index)
    manifest = dict(index["manifests"][0])
    manifest["annotations"] = {**manifest.get("annotations", {}), REF_NAME: tag}
    return {**index, "manifests": [manifest]}


def read_index(layout: Path) -> dict[str, Any]:
    marker = layout / "oci-layout"
    if not marker.is_file():
        raise LayoutError(f"{layout} has no oci-layout file")
    version = json.loads(marker.read_text(encoding="utf-8")).get("imageLayoutVersion")
    if version != LAYOUT_VERSION:
        raise LayoutError(f"{layout} is layout version {version!r}, not {LAYOUT_VERSION}")
    index = json.loads((layout / "index.json").read_text(encoding="utf-8"))
    if not isinstance(index, dict):
        raise LayoutError(f"{layout}/index.json holds no object")
    return index


def normalise(layout: Path, tag: str) -> None:
    """Make *layout*, an engine's output, the contract's: one manifest named *tag*, nothing but the layout.

    BuildKit leaves its empty `ingest/` work directory in the layout it exports.
    """
    index = read_index(layout)
    digest = manifest_digest(index)
    algorithm, _, hex_digest = digest.partition(":")
    if not (layout / "blobs" / algorithm / hex_digest).is_file():
        raise LayoutError(f"{layout} names the manifest {digest}, which it does not hold")
    for extra in sorted(layout.iterdir()):
        if extra.name not in {"oci-layout", "index.json", "blobs"}:
            if not extra.is_dir() or any(extra.iterdir()):
                raise LayoutError(f"{layout} holds {extra.name}, which is not part of an OCI layout")
            extra.rmdir()
    (layout / "index.json").write_text(json.dumps(tagged_index(index, tag), sort_keys=True), encoding="utf-8")
