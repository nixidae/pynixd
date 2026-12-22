"""What the delta-transfer phases share: trees of known files, builds on one receiver, the sender's counters."""

from __future__ import annotations

import re
import shlex
import time
from typing import TYPE_CHECKING

from cloud_helpers import feature_drv
from daemon_helpers import as_tester, path_info, store_path

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine

MIB = 1 << 20
FILES = 80
"""Files of a tree, 1 MiB each: an 80 MiB NAR, over the 64 MiB floor of the delta route."""

type Tree = Mapping[int, str]
"""The tag of each file: two trees share a file where they give it the same tag."""

type Counters = dict[tuple[str, str, str], float]
"""A metric's value by its name, ``store_id`` and ``direction``."""

_SAMPLE = re.compile(r"^(pynixd_store_delta_\w+_total)\{(?P<labels>[^}]*)\} (?P<value>\S+)$")


def tree(tag: str, changed: Mapping[int, str] | None = None) -> Tree:
    """:data:`FILES` files of *tag*, with each index of *changed* from its own tag."""
    return {index: tag for index in range(FILES)} | dict(changed or {})


def _file(directory: str, index: int, tag: str) -> str:
    """One file of random bytes that only *tag* and *index* decide, so two guests write the same file."""
    key = tag.encode().hex().ljust(32, "0")[:32]
    return (
        f"openssl enc -aes-128-ctr -nosalt -K {key} -iv {index:032x} < /dev/zero 2>/dev/null"
        f" | head -c {MIB} > {directory}/f{index}"
    )


async def add_tree(vm: Machine, name: str, files: Tree) -> str:
    """*files* as a path of *vm*'s store, added through pynixd by tester."""
    directory = f"/tmp/trees/{name}"
    script = " && ".join(
        [f"rm -rf {directory}", f"mkdir -p {directory}"]
        + [_file(directory, index, tag) for index, tag in sorted(files.items())]
    )
    await as_tester(vm, script)
    path = store_path(await as_tester(vm, f"nix store add --name src {directory}"))
    await as_tester(vm, f"rm -rf {directory}")
    return path


async def nar_size(vm: Machine, path: str) -> int:
    size = (await path_info(vm, path))["narSize"]
    if not isinstance(size, int):
        raise AssertionError(f"narSize of {path} is {size!r}")
    return size


async def build_on(
    sender: Machine, settings: Mapping[str, str], feature: str, name: str, src: str, *, copy: bool
) -> tuple[str, float]:
    """Build *name* on the receiver with *feature*, with *src* as its input; its output, and the seconds it took.

    With *copy*, the output is *src* and one more file, so it comes back as large as it went.
    """
    script = (
        "${bb}/bin/cp -r $src $out && ${bb}/bin/chmod -R u+w $out && echo " + name + " > $out/stamp"
        if copy
        else "${bb}/bin/ls $src | ${bb}/bin/wc -l > $out"
    )
    drv, out = await feature_drv(sender, settings, name, script, feature, f'src = builtins.storePath "{src}";')
    started = time.monotonic()
    await as_tester(sender, f"nix-store --realise {drv}", timeout=600)
    return out, time.monotonic() - started


async def counters(sender: Machine, settings: Mapping[str, str]) -> Counters:
    """The sender's delta counters, read from its ``/metrics``."""
    text = (await sender.succeed(f"busybox wget -q -O - {shlex.quote(settings['metrics'])}")).stdout
    found: Counters = {}
    for line in text.splitlines():
        if (match := _SAMPLE.match(line)) is None:
            continue
        labels = dict(re.findall(r'(\w+)="([^"]*)"', match["labels"]))
        found[match[1], labels["store_id"], labels["direction"]] = float(match["value"])
    return found


def grown(before: Counters, after: Counters, name: str, store_id: str, direction: str) -> float:
    """How much ``pynixd_store_delta_<name>_total`` of *store_id* and *direction* grew."""
    key = (f"pynixd_store_delta_{name}_total", store_id, direction)
    return after.get(key, 0.0) - before.get(key, 0.0)


def fallbacks(counted: Counters) -> float:
    return sum(value for (name, _, _), value in counted.items() if name == "pynixd_store_delta_fallbacks_total")


async def valid(vm: Machine, path: str) -> bool:
    return (await vm.execute(f"nix-store --check-validity {path}")).returncode == 0


async def leftovers(vm: Machine) -> list[str]:
    """The staging directories left in *vm*'s store."""
    return (await vm.execute("ls -d /nix/store/tmp-* 2>/dev/null")).stdout.split()


async def limit(vm: Machine, rate: str | None) -> None:
    """Shape what *vm* sends on the fleet to *rate*, or take the shaping off."""
    await vm.execute("tc qdisc del dev eth1 root")
    if rate is not None:
        await vm.succeed(f"tc qdisc add dev eth1 root tbf rate {rate} burst 256kb latency 2000ms")
