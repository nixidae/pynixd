"""Siso in a sandboxed derivation, over the REAPI socket pynixd serves to that build (nixidae/nixidae#1599).

pynixd has one build slot and no Nix daemon under it: each action runs in the slot of the build that waits for it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from reapi_guest import first
from reapi_session import Session

if TYPE_CHECKING:
    from vivarium_runner import Machines

FILES: Final = {
    "shared.h": "#define SHARED 1\n",
    "a.c": '#include "shared.h"\nint a(void) { return SHARED; }\n',
    "b.c": '#include "shared.h"\nint b(void) { return SHARED + 1; }\n',
    "c.c": "#include <stdlib.h>\nint c(void) { return abs(-3); }\n",
    "d.c": "int d(void) { return 4; }\n",
}


def same(what: str, got: object, wanted: object) -> None:
    if got != wanted:
        raise AssertionError(f"{what}: {got!r}, not {wanted!r}")
    print(f"{what}: {got!r}")


async def test(vms: Machines) -> None:
    settings = vms.settings
    pynixd = first(vms)
    await pynixd.start(nix=settings["nix"], runner=settings["runner"])
    try:
        await pynixd.copy(*(settings[name] for name in ("python", "builder", "siso", "cc")))
        await check(Session(pynixd, settings))
    finally:
        await pynixd.keep_log()


async def check(session: Session) -> None:
    pynixd, settings = session.pynixd, session.settings
    every = {"a.o", "b.o", "c.o", "d.o"}

    same("nothing cached", await session.compiled("one", FILES), every)
    same("another derivation", await session.compiled("two", FILES), set())
    same(
        "another input",
        await session.compiled("two", FILES, extra='unrelated = builtins.toFile "unrelated" "x";'),
        set(),
    )
    edited = FILES | {"d.c": "int d(void) { return 5; }\n"}
    same("one file", await session.compiled("three", edited), {"d.o"})
    header = FILES | {"shared.h": "#define SHARED 2\n"}
    same("a header", await session.compiled("four", header), {"a.o", "b.o"})

    cc = f'builtins.unsafeDiscardStringContext "{settings["cc"]}"'
    refused = await session.build("five", FILES | {"d.c": "int d(void) { return 6; }\n"}, cc=cc)
    if refused.returncode == 0 or "which is no input of the build that asks" not in refused.stderr:
        raise AssertionError(refused.stderr)
    # `FILES` is cached. The actions are the same, and the compiler is no input.
    refused = await session.build("six", FILES, cc=cc)
    if refused.returncode == 0 or "which is no input of the build that asks" not in refused.stderr:
        raise AssertionError(f"a cached result reached a build without its compiler: {refused.stderr}")

    async def blobs() -> int:
        return int((await pynixd.vm.succeed(f"ls {pynixd.store}/nix/store | grep -c -e -reapi-blob || true")).stdout)

    if not await blobs():
        raise AssertionError("the store holds no blob")
    await pynixd.vm.succeed(f"nix store gc --store '{pynixd.url}'")
    same("blobs after a collection", await blobs(), 0)
