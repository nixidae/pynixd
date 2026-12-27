"""What a builder finds in the sandbox, as `nix-daemon` and as pynixd set it up, both as root with build users.

One derivation prints all it can read of its own process and of its root. The two reports are equal, but for the
lines of `BETTER`, where pynixd differs on purpose.

The guest's `root` suite runs these as root; anywhere else they skip.
"""

from __future__ import annotations

import contextlib
import os
import re
from pathlib import Path
from typing import TYPE_CHECKING, Final

import pytest

from tests._conftest.helpers import rmtree_robust
from tests._conftest.nix_config import for_test_store
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

# Not under /tmp: with build users, Nix refuses a build directory with a world-writable parent.
HERE = Path("/var/lib/pynixd-root-tests/sandbox")

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="build users need root")

# The sandbox's shell has no program beside it, so each line is a builtin's. A line is `<what> <value>`.
PROBE: Final = r"""
say() { echo "$@" >> /shared/report; }
file() { while IFS= read -r line; do say "$1 $line"; done < $1; }
for f in personality cgroup setgroups uid_map gid_map limits autogroup oom_score_adj; do file /proc/self/$f; done
while read -r k v; do
  case $k in Sig*|Shd*|Cap*|Groups:|Uid:|Gid:|NoNewPrivs:|Seccomp*|Umask:) say "status $k $v";; esac
done < /proc/self/status
while read -r id parent dev root at rest; do say "mount $at $rest"; done < /proc/self/mountinfo
for f in /* /.* /dev/* /dev/pts/* /etc/* /sys/* /build/* /build/.* /tmp/* /proc/self/fd/*; do
  kind=other
  [ -f $f ] && kind=file; [ -d $f ] && kind=directory; [ -c $f ] && kind=device; [ -L $f ] && kind="$kind-link"
  [ -r $f ] && kind="$kind r"; [ -w $f ] && kind="$kind w"
  say "path $f $kind"
done
for f in /etc/passwd /etc/group /etc/hosts /etc/nsswitch.conf; do [ -f $f ] && file $f; done
file /proc/sys/kernel/hostname; file /proc/sys/kernel/domainname
for p in /proc/[0-9]*; do say "process $p"; done
export -p | while IFS= read -r line; do say "env $line"; done
(exec 3<> /dev/tty) 2> /dev/null && say "terminal yes" || say "terminal no"
"""

CASES: Final = {
    "plain": "",
    "fixed-output": 'outputHashMode = "flat"; outputHashAlgo = "sha256"; outputHash = builtins.hashString "sha256" "x\\n";',
}

BETTER: Final = {
    r"/proc/self/autogroup ": "a build gives way to other programs on the processor",
    r"/proc/self/oom_score_adj ": "the kernel ends a build before the daemon",
    r"/proc/self/cgroup 0::": "it is `/`, as Nix's with `use-cgroups`; without, Nix's build reads the daemon's own",
    r"(mount|path) /dev/kvm ": "only a build that asks for `kvm` gets it (`_binds`)",
    r"mount /nix/store/[^ /]*-busybox-[^ /]* ": "Nix binds its shell's store path, which is not valid in this store",
}
"""The start of a line, as a pattern, and why pynixd's differs."""


@pytest.fixture(autouse=True)
def _clean() -> None:
    rmtree_robust(HERE)


@contextlib.asynccontextmanager
async def _serve(tmp_path: Path, side: Side) -> AsyncIterator[str]:
    root = HERE / side.name / "store"
    socket = tmp_path / f"{side.name}.sock"
    nix_config = for_test_store(substituters=())
    nix_config.build_users_group = "nixbld"
    spec = make_test_spec(store_id="local", store_path=root, no_probe=True, nix_config=nix_config)
    async with serve(side, spec, socket):
        yield f"unix://{socket}?root={root}"


def _comparable(line: str) -> str:
    """*line* without what differs from one build to the next, whoever runs it."""
    line = re.sub(r"\b(master|shared|propagate_from):\d+", r"\1:N", line)
    return re.sub(r"/[^ ]*-probe\.drv\.chroot", "/CHROOT", line)


async def _report(tmp_path: Path, side: Side, extra: str) -> list[str]:
    shared = HERE / f"shared-{side.name}"
    shared.mkdir(parents=True)
    shared.chmod(0o777)
    script = PROBE.replace("\\", "\\\\").replace('"', '\\"').replace("${", "\\${")
    expression = (
        f'derivation {{ name = "probe"; system = builtins.currentSystem; {extra} builder = "/bin/sh";'
        f' args = [ "-c" "{script} echo x > $out" ]; }}'
    )
    options = ["--option", "extra-sandbox-paths", f"/shared={shared}"]
    async with _serve(tmp_path, side) as url:
        rc, _out, _err, both = await run_subproc(
            [NIX_BIN, "build", "--store", url, "--impure", "--no-link", *options, "--expr", expression]
        )
    assert rc == 0, both
    return [_comparable(line) for line in (shared / "report").read_text().splitlines()]


@pytest.mark.parametrize("extra", CASES.values(), ids=CASES)
async def test_a_builder_finds_what_nix_gives_it(tmp_path: Path, extra: str) -> None:
    nix = await _report(tmp_path, Side.daemon, extra)
    ours = await _report(tmp_path, Side.pynixd, extra)
    assert len(nix) > 80, "the probe read nothing"
    better = re.compile("|".join(BETTER))
    differs = [f"nix:    {line}" for line in nix if line not in ours and not better.match(line)]
    differs += [f"pynixd: {line}" for line in ours if line not in nix and not better.match(line)]
    assert not differs, "\n".join(differs)
    assert "/proc/self/cgroup 0::/" in ours, "a name that changes with each build"
