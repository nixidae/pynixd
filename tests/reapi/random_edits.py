"""Random edits of a random C project, built by Siso: each step compiles what a model of the includes says.

The model knows which files a compile reads, by name and content. A step compiles an object when no step before it
read the same. Siso also counts a header that another hides on the search path, where more than one file includes it:
a step may compile an object when no step before it could have read the same. The builder compiles each object again without the server, and the bytes must be the same.
"""

from __future__ import annotations

import dataclasses
import random
import re
from typing import TYPE_CHECKING, Final

from reapi_guest import first
from reapi_session import Session

if TYPE_CHECKING:
    from vivarium_runner import Machines

SEEDS: Final = tuple(range(1, 9))
STEPS: Final = 12
SOURCES: Final = 24
HEADERS: Final = 16
SEARCH: Final = ("early", "late")
_INCLUDE: Final = re.compile(r'^#include "(.*)"$', re.MULTILINE)

type Files = dict[str, str]


def project(rng: random.Random) -> Files:
    """Headers in `late` that include headers after them, and sources that include any."""
    # Each compile also reads whether a search directory is there, so both are from the start.
    files = {"early/keep": ""}
    for index in range(HEADERS):
        after = rng.sample(range(index + 1, HEADERS), k=min(rng.randrange(3), HEADERS - index - 1))
        includes = "".join(f'#include "h{other}.h"\n' for other in sorted(after))
        files[f"late/h{index}.h"] = f"#pragma once\n{includes}#define H{index} {rng.randrange(100)}\n"
    for index in range(SOURCES):
        used = sorted(rng.sample(range(HEADERS), k=rng.randrange(1, 4)))
        includes = "".join(f'#include "h{header}.h"\n' for header in used)
        value = " + ".join(f"H{header}" for header in used)
        files[f"s{index}.c"] = f"{includes}int s{index}(void) {{ return {value}; }}\n"
    return files


def read(files: Files, source: str, *, hidden: bool = False) -> frozenset[tuple[str, str]]:
    """Each file a compile of *source* reads, with its text. *hidden* takes each file that an include could name."""
    seen: dict[str, str] = {}
    pending = [source]
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen[name] = files[name]
        for wanted in _INCLUDE.findall(files[name]):
            # A quoted include is in the directory of the file that includes it, or else on the search path.
            own = name.rpartition("/")[0]
            places = [f"{directory}/{wanted}" for directory in ([own, *SEARCH] if own else SEARCH)]
            there = [at for at in places if at in files]
            pending += there if hidden else there[:1]
    return frozenset(seen.items())


@dataclasses.dataclass
class Edits:
    rng: random.Random
    history: list[Files]

    def step(self, files: Files) -> tuple[str, Files]:
        kind = self.rng.choice(
            (self.header, self.sources, self.shadow, self.unshadow, self.revert, self.comment, self.unread)
        )
        return kind.__name__, kind(dict(files))

    def _header(self, files: Files) -> str:
        return self.rng.choice(sorted(name for name in files if re.search(r"/h\d+\.h$", name)))

    def _other(self, text: str) -> str:
        """*text* with another value for its macro."""
        return re.sub(r"(#define \w+) \d+", lambda found: f"{found[1]} {self.rng.randrange(1000)}", text)

    def header(self, files: Files) -> Files:
        for _ in range(self.rng.randrange(1, 3)):
            name = self._header(files)
            files[name] = self._other(files[name])
        return files

    def sources(self, files: Files) -> Files:
        for name in self.rng.sample(sorted(name for name in files if name.endswith(".c")), k=self.rng.randrange(1, 5)):
            files[name] = files[name].replace("; }", " + 1; }")
        return files

    def shadow(self, files: Files) -> Files:
        """A header that the search finds before the one it found: no file that a compile read has changed."""
        name = self._header(files).rpartition("/")[2]
        files[f"early/{name}"] = files[f"late/{name}"]
        files[f"early/{name}"] = self._other(files[f"early/{name}"])
        return files

    def unshadow(self, files: Files) -> Files:
        for name in [name for name in sorted(files) if name.startswith("early/h")][:1]:
            del files[name]
        return files

    def revert(self, files: Files) -> Files:
        return dict(self.rng.choice(self.history))

    def comment(self, files: Files) -> Files:
        name = self._header(files)
        files[name] += "/* a comment */\n"
        return files

    def unread(self, files: Files) -> Files:
        files["early/unread.h"] = f"#define UNREAD {self.rng.randrange(1000)}\n"
        files["notes"] = f"{self.rng.randrange(1000)}\n"
        return files


async def test(vms: Machines) -> None:
    pynixd, settings = first(vms), vms.settings
    # The phase before this one collected the store.
    await pynixd.copy(*(settings[name] for name in ("runner", "python", "builder", "siso", "cc")))
    session = Session(pynixd, settings)
    for seed in SEEDS:
        await run(session, seed)


async def run(session: Session, seed: int) -> None:
    rng = random.Random(seed)
    files = project(rng)
    edits = Edits(rng, [files])
    known: set[frozenset[tuple[str, str]]] = set()
    kind = "new"
    for step in range(STEPS):
        # A seed's comment keeps its project from being another seed's.
        tree = {name: f"/* seed {seed} */\n{text}" if name.endswith(".c") else text for name, text in files.items()}
        objects = {name: f"{name.removesuffix('.c')}.o" for name in tree if name.endswith(".c")}
        must = {name: read(tree, name) for name in objects}
        may = {name: read(tree, name, hidden=True) for name in objects}
        wanted = {objects[name] for name, what in must.items() if what not in known}
        allowed = {objects[name] for name, what in may.items() if what not in known}
        got = await session.compiled(
            f"seed{seed}-{step}", tree, extra='flags = "-I../../src/early -I../../src/late"; check = "1";'
        )
        if not wanted <= got <= allowed:
            extra, missed = sorted(got - allowed), sorted(wanted - got)
            raise AssertionError(f"seed {seed}, step {step}, {kind}: compiled besides {extra}, and not {missed}")
        print(
            f"seed {seed}, step {step}, {kind}: {len(got)} of {len(objects)}, {len(got - wanted)} for a hidden header"
        )
        known |= {*must.values(), *may.values()}
        edits.history.append(files)
        kind, files = edits.step(files)
