"""ValidPathInfo — StorePath + UnkeyedValidPathInfo as nested fields."""

from __future__ import annotations

from .context import WriteContext
from .io import BytesWriter
from .path_info import UnkeyedValidPathInfo
from .store_path import StorePath
from .wire_message import WireModel


class ValidPathInfo(WireModel):
    """Wire mirror of ValidPathInfo.

    Wire order: ``path`` then all ``info`` fields inline.
    ``WireModel`` serializes nested ``WireModel`` fields inline,
    so this produces the correct flat wire format.
    """

    path: StorePath
    info: UnkeyedValidPathInfo

    async def bytes_wire(self, version: int = 0, features: frozenset[str] = frozenset()) -> bytes:
        """Serialize this ValidPathInfo to bytes (in-memory BytesWriter is sync)."""
        buf = BytesWriter()
        ctx = WriteContext(writer=buf, version=version, features=features)
        await self.to_writer(ctx)
        return buf.bytes()

    def to_narinfo(self) -> str:
        nar_hash = str(self.info.nar_hash)
        if not nar_hash.startswith("sha256:"):
            nar_hash = f"sha256:{nar_hash}"

        path_hash = self.path.hash_part()
        lines = [
            f"StorePath: {self.path}",
            f"URL: nar/{path_hash}.nar",
            "Compression: none",
            f"NarHash: {nar_hash}",
            f"NarSize: {self.info.nar_size}",
        ]

        if self.info.references:
            refs = " ".join(sorted(ref.name for ref in self.info.references))
            lines.append(f"References: {refs}")

        if self.info.deriver:
            lines.append(f"Deriver: {self.info.deriver.name}")

        lines.extend(f"Sig: {sig.to_str()}" for sig in sorted(self.info.sigs, key=str))

        if self.info.ca:
            lines.append(f"CA: {self.info.ca}")

        if self.info.provenance:
            lines.append(f"Provenance: {self.info.provenance}")

        return "\n".join(lines) + "\n"
