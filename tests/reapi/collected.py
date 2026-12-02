"""pynixd's own collector and REAPI results: what no build used for `gc_max_age` goes, and the rest stays."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final

from reapi_guest import Pynixd
from reapi_session import Session

if TYPE_CHECKING:
    from vivarium_runner import Machines

MAX_AGE: Final = 3600
FILES: Final = {
    "shared.h": "#define SHARED 10\n",
    "a.c": '#include "shared.h"\nint a(void) { return SHARED; }\n',
    "b.c": '#include "shared.h"\nint b(void) { return SHARED + 1; }\n',
    "d.c": "int d(void) { return 40; }\n",
}


class Store:
    def __init__(self, vms: Machines) -> None:
        self.pynixd = Pynixd(vms["machine"], "collected")
        self.settings: dict[str, Any] = vms.settings  # the JSON of the test's `settings`
        self.session = Session(self.pynixd, self.settings)
        self._builds = 0

    async def start(self) -> None:
        local = {"gc_max_age": MAX_AGE, "gc_allow_execute": True}
        await self.pynixd.start(nix=self.settings["nix"], runner=self.settings["runner"], local=local)

    async def compiled(self, files: dict[str, str], *, extra: str = "", fails: bool = False) -> set[str]:
        """The objects that the store had no result of, in a build that the store never had."""
        await self.pynixd.copy(*(self.settings[name] for name in ("runner", "python", "builder", "siso", "cc")))
        self._builds += 1
        name = f"collected-{self._builds}"
        if not fails:
            return await self.session.compiled(name, files, extra=extra)
        built = await self.session.build(name, files, extra=extra)
        if built.returncode == 0:
            raise AssertionError("the build did not fail")
        return set()

    async def later(self) -> None:
        """Twice `MAX_AGE` goes by."""
        database = f"{self.pynixd.store}/nix/var/nix/db/db.sqlite"
        await self.pynixd.vm.succeed(f"systemctl stop {self.pynixd.unit}")
        await self.pynixd.vm.succeed(
            f"sqlite3 {database} 'update ValidPaths set registrationTime = registrationTime - {2 * MAX_AGE}; "
            f"update PynixdPathAccess set lastReferencedAt = lastReferencedAt - {2 * MAX_AGE};'"
        )
        await self.start()

    async def collect(self) -> None:
        # The flush of the access times waits, and a stop does not.
        await self.pynixd.vm.succeed(f"systemctl stop {self.pynixd.unit}")
        await self.start()
        done = await self.pynixd.vm.succeed(f"pynixd gc --execute --socket /run/reapi/{self.pynixd.name}.sock")
        print(done.stdout.strip().splitlines()[-1:])


def same(what: str, got: set[str], wanted: set[str]) -> None:
    if got != wanted:
        raise AssertionError(f"{what}: {sorted(got)}, not {sorted(wanted)}")
    print(f"{what}: {sorted(got)}")


async def test(vms: Machines) -> None:
    store = Store(vms)
    await store.start()
    try:
        await check(store)
    finally:
        await store.pynixd.keep_log()


async def check(store: Store) -> None:
    comment = FILES | {"d.c": "int d(void) { return 40; } /* forty */\n"}
    same("nothing cached", await store.compiled(FILES), {"a.o", "b.o", "d.o"})
    await store.collect()
    same("fresh results", await store.compiled(FILES), set())

    await store.later()
    # A new action whose object an old result has too, and two old results in use.
    same("a comment", await store.compiled(comment), {"d.o"})
    await store.collect()
    same("a new result with an old blob, and results in use", await store.compiled(comment), set())
    same("a result that nothing used", await store.compiled(FILES), {"d.o"})

    new = FILES | {"e.c": "int e(void) { return 50; }\n"}
    await store.compiled(new, extra='fail = "1";', fails=True)
    await store.collect()
    same("after a build that failed", await store.compiled(new), set())

    await store.later()
    await store.collect()
    same("after all that time", await store.compiled(new), {"a.o", "b.o", "d.o", "e.o"})
