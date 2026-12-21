#!/usr/bin/env agent-python
"""Drive ImpureCachePlugin.prepare as local.py does, in a user namespace with a tmpfs cache root."""

from __future__ import annotations

import ctypes
import os
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import anyio

sys.path.insert(0, str(Path.home() / "Code/nixidae-impure-cache/pynixd/pynixd-store/src"))
from pynixd_store.builder import impure_cache  # noqa: E402
from pynixd_store.builder.users import BuildUser  # noqa: E402

libc = ctypes.CDLL(None, use_errno=True)


def build(key: str, uid: int, name: str) -> Any:  # Any: a stand-in for PluginBuild
    drv = SimpleNamespace(env={impure_cache.KEY_ATTRIBUTE: key}, required_system_features=())
    return SimpleNamespace(drv=drv, user=BuildUser(uid, uid, -1), on_host=True, drv_path=SimpleNamespace(name=name))


def sandboxed_write(source: Path, uid: int, stamp: int) -> int:
    """child.py's shape: new userns mapping 1000 to *uid*, bind the source, write and touch as 1000."""
    target = Path(tempfile.mkdtemp())
    os.chmod(target, 0o777)
    ready_r, ready_w = os.pipe()
    go_r, go_w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNS)
        os.write(ready_w, b"x")
        os.read(go_r, 1)
        code = 1
        try:
            if libc.mount(os.fsencode(source), os.fsencode(target), None, 4096 | 16384, None) != 0:
                raise OSError(ctypes.get_errno(), "bind")
            os.setgid(1000)
            os.setuid(1000)
            (target / f"obj-{stamp}.o").write_text("x")
            if (target / "obj-1.o").exists():
                os.utime(target / "obj-1.o", (stamp, stamp))
            code = 0
        except BaseException as e:  # noqa: BLE001 -- the child reports and exits
            print("child:", repr(e), flush=True)
        finally:
            os._exit(code)
    os.read(ready_r, 1)
    for f, line in (("uid_map", f"1000 {uid} 1"), ("setgroups", "deny"), ("gid_map", f"1000 {uid} 1")):
        Path(f"/proc/{pid}/{f}").write_text(line + "\n")
    os.write(go_w, b"x")
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])


async def main() -> None:
    base = Path(tempfile.mkdtemp())
    libc.mount(b"tmpfs", os.fsencode(base), b"tmpfs", 0, b"mode=0755")
    plugin = impure_cache.ImpureCachePlugin(base / "cache")
    tree = base / "cache" / "chromium" / "tree"

    async with plugin.prepare(build("chromium", 1001, "a.drv")) as adds:
        print("bind:", adds.binds[0].target, adds.env)
        print("first build user 1001:", sandboxed_write(adds.binds[0].source, 1001, 1))
    async with plugin.prepare(build("chromium", 1002, "b.drv")) as adds:
        print("second build user 1002:", sandboxed_write(adds.binds[0].source, 1002, 2))
    print("on disk owners:", sorted((p.name, p.stat().st_uid) for p in tree.iterdir()))
    print("obj-1 mtime set by the second user:", int((tree / "obj-1.o").stat().st_mtime))
    print("mounts left:", list((base / "cache" / ".mounts").iterdir()))

    order: list[str] = []

    async def hold(name: str, uid: int) -> None:
        async with plugin.prepare(build("chromium", uid, name)):
            order.append(f"{name}+")
            await anyio.sleep(0.3)
            order.append(f"{name}-")

    async def other() -> None:
        async with plugin.prepare(build("electron", 1005, "o.drv")):
            order.append("other")

    start = time.monotonic()
    async with anyio.create_task_group() as tg:
        tg.start_soon(hold, "c", 1003)
        await anyio.sleep(0.05)
        tg.start_soon(hold, "d", 1004)
        tg.start_soon(other)
    print("order:", order, f"{time.monotonic() - start:.2f}s")
    print("reclaimable:", [(p.name, p.garbage) for p in await plugin.reclaimable()])
    print(
        "reclaim electron:",
        await plugin.reclaim(next(p for p in await plugin.reclaimable() if p.name == "electron"), None),
    )


anyio.run(main)
