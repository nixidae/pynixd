"""The build VM's command line and its report (`pynixd_store/builder/vm.py`, nixidae/nixidae#1186).

The guest sees a store path only through an allowlist, so what the allowlists hold decides what a builder
that escapes the helper can read. These tests pin it; a VM build itself needs `/dev/kvm`.
"""

from __future__ import annotations

import dataclasses
import shutil
from pathlib import Path

import pytest

from nix_daemon_protocol.store_path import StorePath
from pynixd_store.builder.vm import BuildVm, GuestEnd, allow, ending, status, unshareable

HELPER = "/nix/store/aaaa-venv"
INPUT = "/nix/store/bbbb-input"
SHELL = "/nix/store/cccc-busybox"


def _vm() -> BuildVm:
    return BuildVm(
        launcher=Path("/nix/store/dddd-pynixd-krun/bin/pynixd-krun"),
        init=Path("/nix/store/eeee-init/bin/pynixd-krun-init"),
        python=Path(f"{HELPER}/bin/python"),
        mkfs=Path("/nix/store/gggg-xfsprogs/bin/mkfs.xfs"),
        helper_closure=frozenset({HELPER}),
        memory_mib=512,
        cpus=1,
        dax_window_mib=64,
        disk_gib=1,
    )


def _argv(
    tmp_path: Path,
    real_store: Path,
    sources: tuple[str, ...] = (),
    cgroup: Path | None = None,
    net_fd: int | None = None,
    socket_owner: tuple[int, int] | None = None,
) -> list[str]:
    return _vm().argv(
        top=tmp_path / "top",
        host=tmp_path / "host",
        chroot_parent=real_store / "ffff-x.drv.chroot",
        real_store_dir=real_store,
        visible=[StorePath(INPUT)],
        sources=sources,
        spec_file=tmp_path / "top/spec.json",
        build_dir=tmp_path / "top/build",
        cgroup=cgroup,
        net_fd=net_fd,
        socket_owner=socket_owner,
    )


def _shares(argv: list[str]) -> dict[str, list[str]]:
    """Each `--ro` share's root and its allowlist's lines, in mount order."""
    shares: dict[str, list[str]] = {}
    for arg in argv[: argv.index("--")]:
        if arg.startswith("--ro="):
            root, _, allowlist = arg.removeprefix("--ro=").rpartition(":")
            shares[root] = Path(allowlist).read_text().splitlines()
    return shares


def test_a_relocated_store_and_the_host_store_each_show_their_own_paths(tmp_path: Path) -> None:
    (tmp_path / "host").mkdir()
    real = tmp_path / "root/nix/store"
    argv = _argv(tmp_path, real, sources=(f"{SHELL}/bin/busybox",))

    shares = _shares(argv)
    assert list(shares) == ["/nix/store", str(real)], "the shorter path mounts first"
    assert shares["/nix/store"] == [HELPER, SHELL]
    assert shares[str(real)] == [str(real / "bbbb-input"), str(real / "ffff-x.drv.chroot")]
    assert [a for a in argv if a.startswith("--rw=")] == [
        f"--rw={tmp_path / 'top'}",
        f"--rw={real / 'ffff-x.drv.chroot'}",
    ], "the shallower path mounts first"
    assert f"--cwd={tmp_path / 'top'}" in argv
    assert "--negative-timeout=86400000" in argv
    assert f"--disk={tmp_path / 'host/build.xfs'}:{tmp_path / 'top/build'}" in argv
    assert argv[argv.index("--") + 1 :] == [
        f"{HELPER}/bin/python",
        "-I",
        "-m",
        "pynixd_store.builder.child",
        str(tmp_path / "top/spec.json"),
        "3",
    ]


def test_the_launcher_reports_the_vms_host_cost_and_joins_the_cgroup(tmp_path: Path) -> None:
    """The VMM ends with `_exit`, so the launcher's parent writes what it used. nixidae/nixidae#1187."""
    (tmp_path / "host").mkdir()
    real = tmp_path / "root/nix/store"
    without = _argv(tmp_path, real)
    with_cgroup = _argv(tmp_path, real, cgroup=Path("/sys/fs/cgroup/pynixd/build-1"))

    assert f"--usage={tmp_path / 'host/vm-usage.json'}" in without
    assert not [a for a in without if a.startswith("--cgroup")]
    assert "--cgroup=/sys/fs/cgroup/pynixd/build-1" in with_cgroup[: with_cgroup.index("--")]


def test_the_host_store_is_one_share_with_every_path(tmp_path: Path) -> None:
    (tmp_path / "host").mkdir()
    shares = _shares(_argv(tmp_path, Path("/nix/store")))
    assert shares == {"/nix/store": [HELPER, INPUT, "/nix/store/ffff-x.drv.chroot"]}


def test_a_directory_outside_the_stores_is_a_writable_share_of_its_own(tmp_path: Path) -> None:
    """`programs.ccache`'s cache and `/run/binfmt`: Nix binds them read-write, and the host's permissions decide.

    The share is the directory itself, so the guest sees nothing beside it; one inside another is in its share.
    """
    (tmp_path / "host").mkdir()
    cache = tmp_path / "var/cache/ccache"
    (cache / "inner").mkdir(parents=True)
    (tmp_path / "var/cache/secret").mkdir()
    sources = (str(cache), str(cache / "inner"), str(tmp_path / "missing"))
    argv = _argv(tmp_path, tmp_path / "root/nix/store", sources=sources)

    rw = [a.removeprefix("--rw=") for a in argv if a.startswith("--rw=")]
    assert rw.count(str(cache)) == 1
    assert str(cache / "inner") not in rw
    assert str(tmp_path / "missing") not in rw, "a missing source is left to the helper to report"
    assert not any(root.startswith(str(tmp_path / "var")) for root in _shares(argv))


def _kinds(argv: list[str]) -> dict[str, tuple[str, list[str] | None]]:
    """Each share's root: its kind, and its allowlist's lines when it has one."""
    kinds: dict[str, tuple[str, list[str] | None]] = {}
    for arg in argv[: argv.index("--")]:
        kind, _, value = arg.removeprefix("--").partition("=")
        if kind == "rw":
            kinds[value] = (kind, None)
        elif kind in {"ro", "rw-allow"}:
            root, _, allowlist = value.rpartition(":")
            kinds[root] = (kind, Path(allowlist).read_text().splitlines())
    return kinds


def test_a_file_outside_the_stores_is_its_parent_showing_the_file_alone(tmp_path: Path) -> None:
    """virtio-fs mounts a directory only: the kernel fixes its root's mode at `S_IFDIR`. The share of the
    file's parent is writable and lists the file alone, as Nix binds the file read-write."""
    (tmp_path / "host").mkdir()
    etc = tmp_path / "etc"
    etc.mkdir()
    (etc / "netrc").touch()
    (etc / "machines").touch()
    (etc / "shadow").touch()
    (etc / "nix").mkdir()
    sources = (str(etc / "netrc"), str(etc / "machines"), str(etc / "nix"))
    kinds = _kinds(_argv(tmp_path, tmp_path / "root/nix/store", sources=sources))

    assert kinds[str(etc)] == ("rw-allow", [str(etc / "machines"), str(etc / "netrc"), str(etc / "nix")])
    assert str(etc / "nix") not in kinds, "a directory inside a filtered share shows through it"


def test_a_file_inside_a_shared_directory_needs_no_share_of_its_own(tmp_path: Path) -> None:
    (tmp_path / "host").mkdir()
    cache = tmp_path / "ccache"
    cache.mkdir()
    (cache / "conf").touch()
    kinds = _kinds(_argv(tmp_path, tmp_path / "root/nix/store", sources=(str(cache / "conf"), str(cache))))

    assert kinds[str(cache)] == ("rw", None)


def test_a_recursive_build_reaches_the_host_over_vsock_and_caches_no_missing_name(tmp_path: Path) -> None:
    """The guest's init listens at the store's socket in the build directory, and the helper gets its control
    socket as descriptor 4. A path the builder adds joins the store's allowlist, so no lookup may stay negative."""
    (tmp_path / "host").mkdir()
    real = tmp_path / "root/nix/store"
    argv = _vm().argv(
        top=tmp_path / "top",
        host=tmp_path / "host",
        chroot_parent=real / "ffff-x.drv.chroot",
        real_store_dir=real,
        visible=[StorePath(INPUT)],
        sources=(),
        spec_file=tmp_path / "top/spec.json",
        build_dir=tmp_path / "top/build",
        recursive=True,
    )

    assert "--negative-timeout=0" in argv
    assert "--vsock-fd=4:vm-control.sock" in argv
    assert f"--vsock-listen={tmp_path / 'top/build/.nix-socket'}:vm-builder.sock" in argv
    assert argv[-2:] == ["3", "4"]
    store = tmp_path / "host/vm-allowlist-store"
    assert f"--ro={real}:{store}" in argv
    allow(tmp_path / "host", real, StorePath("/nix/store/hhhh-added"))
    assert store.read_text().splitlines() == [
        str(real / "bbbb-input"),
        str(real / "ffff-x.drv.chroot"),
        str(real / "hhhh-added"),
    ]


def test_a_build_without_the_socket_has_no_vsock(tmp_path: Path) -> None:
    (tmp_path / "host").mkdir()
    argv = _argv(tmp_path, tmp_path / "root/nix/store")
    assert not [a for a in argv if a.startswith("--vsock")]
    assert argv[-1] == "3"


def test_a_build_without_passt_has_no_nic(tmp_path: Path) -> None:
    (tmp_path / "host").mkdir()
    assert not [a for a in _argv(tmp_path, tmp_path / "root/nix/store") if a.startswith("--net")]


def test_a_network_build_gets_a_nic_on_passts_peer(tmp_path: Path) -> None:
    (tmp_path / "host").mkdir()
    argv = _argv(tmp_path, tmp_path / "root/nix/store", net_fd=7)
    assert [a for a in argv if a.startswith("--net")] == ["--net=7:10.90.35.2/24:10.90.35.1:65520"]


def test_a_macs_guest_boots_its_kernel_and_shares_rosetta_with_tso_for_x86_64_alone(tmp_path: Path) -> None:
    """nixidae/nixidae#1149: libkrunfw is a Linux library, so a Mac names the kernel; TSO is x86_64's."""
    (tmp_path / "host").mkdir()
    mac = dataclasses.replace(
        _vm(), kernel=Path("/nix/store/kkkk-libkrunfw/share/libkrunfw/Image"), rosetta=Path("/Library/Rosetta")
    )
    flags = ("--kernel", "--rosetta", "--tso")
    for tso in (False, True):
        launch = mac.argv(
            top=tmp_path / "top",
            host=tmp_path / "host",
            chroot_parent=tmp_path / "store/ffff-x.drv.chroot",
            real_store_dir=tmp_path / "store",
            visible=[],
            sources=(),
            spec_file=tmp_path / "top/spec.json",
            build_dir=tmp_path / "top/build",
            tso=tso,
        )
        assert [a for a in launch if a.startswith(flags)] == [
            "--kernel=/nix/store/kkkk-libkrunfw/share/libkrunfw/Image",
            "--rosetta=/Library/Rosetta",
            *(["--tso"] if tso else []),
        ]
    assert not [a for a in _argv(tmp_path, tmp_path / "store") if a.startswith(flags)]


async def test_a_macs_build_directory_is_an_ext4_image_holding_the_builders_files(tmp_path: Path) -> None:
    """mkfs.xfs builds on Linux only; `mke2fs -d` fills an ext4 image the same way, unprivileged."""
    mke2fs = shutil.which("mke2fs")
    if mke2fs is None:
        pytest.skip("no mke2fs on PATH")
    build = tmp_path / "top/build"
    build.mkdir(parents=True)
    (build / "env-vars").write_text("x\n")
    vm = dataclasses.replace(_vm(), mkfs=Path(mke2fs))
    (tmp_path / "host").mkdir()
    await vm.make_disk(tmp_path / "host", build)
    with (tmp_path / "host/build.xfs").open("rb") as image:
        superblock = image.read(2048)[1024:]
    # ext4's magic is at offset 56 of the superblock, which starts at byte 1024.
    assert superblock[56:58] == b"\x53\xef"


def test_a_build_user_owns_the_socket_and_the_helper_stays_the_launchers(tmp_path: Path) -> None:
    """As root, the helper is the guest's root (no `--uid`), and a recursive build's socket the build user's."""
    (tmp_path / "host").mkdir()
    real = tmp_path / "root/nix/store"
    assert not [a for a in _argv(tmp_path, real) if a.startswith(("--socket-owner", "--uid"))]
    argv = _argv(tmp_path, real, socket_owner=(30000, 30001))
    assert [a for a in argv if a.startswith(("--socket-owner", "--uid"))] == ["--socket-owner=30000:30001"]


def test_only_a_file_in_the_root_is_unshareable(tmp_path: Path) -> None:
    (tmp_path / "netrc").touch()
    real = tmp_path / "root/nix/store"
    assert unshareable([f"{SHELL}/bin/busybox", str(tmp_path), str(tmp_path / "netrc")], real) is None


def test_the_guest_reports_an_exit_a_signal_its_init_error_or_nothing(tmp_path: Path) -> None:
    assert ending(tmp_path) is None
    assert status(tmp_path) == ""
    (tmp_path / "vm-exit").write_text("exit 7\n")
    assert ending(tmp_path) == GuestEnd(7)
    (tmp_path / "vm-exit").write_text("signal 9\n")
    assert ending(tmp_path) == GuestEnd(-9)
    (tmp_path / "vm-exit").write_text("init /nonexistent: No such file or directory\n")
    assert ending(tmp_path) == GuestEnd(None, "/nonexistent: No such file or directory")
    (tmp_path / "vm-status").write_text("mounting: denied")
    assert status(tmp_path) == "mounting: denied"


def test_no_share_shows_what_the_host_uses_while_the_guest_runs(tmp_path: Path) -> None:
    """The guest's kernel writes each `--rw` share as it likes: its own allowlist there would show it the whole store."""
    (tmp_path / "host").mkdir()
    argv = _argv(tmp_path, tmp_path / "root/nix/store", sources=(f"{SHELL}/bin/busybox",))
    shares = _kinds(argv)
    used = [a.rpartition(":")[2] for a in argv if a.startswith(("--ro=", "--rw-allow="))]
    used += [a.partition("=")[2].partition(":")[0] for a in argv if a.startswith(("--disk=", "--usage="))]
    assert len(used) == 4
    for file in map(Path, used):
        assert file.parent == tmp_path / "host"
        assert not [root for root, (kind, _) in shares.items() if kind != "ro" and file.is_relative_to(root)]


@pytest.mark.parametrize("report", ["exit", "exit x", "exit -1", "exit 1000", "exit 00000000001", "stopped 1", "\xff"])
def test_a_report_that_no_init_writes_stops_the_build_and_no_more(tmp_path: Path, report: str) -> None:
    (tmp_path / "vm-exit").write_text(report, encoding="latin-1")
    assert ending(tmp_path) == GuestEnd(None, "its report of the exit is not readable")
