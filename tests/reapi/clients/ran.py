"""Which objects each arm of a real project is to build (`real.nix`): `$out/<arm>`, an object a line."""

from __future__ import annotations

import json
import os
from pathlib import Path, PurePosixPath


def object_name(depfile: Path) -> str:
    # The first output of automake's compile is the dependency file, by another name.
    return depfile.stem if depfile.suffix == ".d" else f"{depfile.stem}.Tpo"


def words(depfile: Path) -> list[str]:
    return depfile.read_text().replace("\\\n", " ").split()


def reads(depfile: Path) -> frozenset[str]:
    """The names of the files: the directories are relative to a directory that each build system chooses."""
    return frozenset(PurePosixPath(word.rstrip(":")).name for word in words(depfile))


def sent(depfile: Path) -> bool:
    """automake writes `# dummy` for what it does not compile. recc itself runs what writes to `../`."""
    return not words(depfile)[0].startswith(("#", "../"))


def main() -> None:
    out = Path(os.environ["RAN"])
    out.mkdir()
    had: set[tuple[Path, frozenset[str]]] = set()
    for arm in json.loads(os.environ["ARMS"]):
        edits = frozenset(PurePosixPath(edit).name for edit in arm["edits"])
        root = Path(arm["deps"])
        depfiles = [path for path in sorted(root.rglob("*")) if path.is_file() and sent(path)]
        actions = {path: (path.relative_to(root), edits & reads(path)) for path in depfiles}
        ran = [object_name(path) for path, action in actions.items() if action not in had]
        ran += arm["more"]
        had |= set(actions.values())
        out.joinpath(arm["name"]).write_text("".join(f"{name}\n" for name in sorted(ran)))


main()
