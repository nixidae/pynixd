"""The tarball on a machine with no Nix: unpack, install, then a user's work through pynixd alone.

A user builds, copies the output to a binary cache, deletes it and gets it
back by substitution. Each request goes to pynixd on the daemon socket; no
nix-daemon runs on the guest.
"""

from __future__ import annotations

import shlex

from vivarium_runner import Machine, Machines

NIX = "/nix/var/nix/profiles/default/bin/nix"
FIRST_OUT = "/var/tmp/installer-first-out"
NIX_DAEMON_OPEN_FILES = 1048576
"""``LimitNOFILE=`` of Nix's own ``nix-daemon.service``."""


async def as_tester(vm: Machine, command: str) -> str:
    """`command`'s stdout alone, run as tester; stderr still reaches a failure's message."""
    out = "/tmp/as-tester.out"
    await vm.succeed(f"su - tester -c {shlex.quote(command)} > {out}", timeout=300)
    said = await vm.files.read_text(out)
    await vm.files.remove(out)
    return said.strip()


def expression(python: str, system: str) -> str:
    """A derivation whose builder is the closure's own Python: the store holds nothing else."""
    return (
        "derivation {"
        ' name = "pynixd-installer-check";'
        f' system = "{system}";'
        f' builder = "${{builtins.storePath "{python}"}}";'
        ' args = [ "-c" "import os; open(os.environ[\\"out\\"], \\"w\\").write(\\"built\\\\n\\")" ];'
        " }"
    )


def pass_as_file(python: str, system: str) -> str:
    """A build that chmods its `passAsFile` file, as stdenv does with `.attr-*` (nixidae/nixidae#1198).

    Its output holds the file's text, then the most files the build may open.
    """
    script = (
        "import os, resource; p = os.environ['notePath']; os.chmod(p, 0o644); "
        "print(open(p).read(), resource.getrlimit(resource.RLIMIT_NOFILE)[1], "
        "sep='\\\\n', file=open(os.environ['out'], 'w'))"
    )
    return (
        "derivation {"
        ' name = "pynixd-installer-pass-as-file";'
        f' system = "{system}";'
        f' builder = "${{builtins.storePath "{python}"}}";'
        ' note = "owned by the build user";'
        ' passAsFile = [ "note" ];'
        f' args = [ "-c" "{script}" ];'
        " }"
    )


async def test(vms: Machines) -> None:
    vm = vms["runner"]
    try:
        await work(vms, vm)
    finally:
        log = "\n".join(await vm.units.messages("pynixd"))
        (vms.artifacts / "runner" / "pynixd.log").write_text(log)


async def work(vms: Machines, vm: Machine) -> None:
    settings = vms.settings
    assert not await vm.files.exists("/nix/var/nix/db/db.sqlite"), "/nix/var/nix/db/db.sqlite is there"
    await vm.succeed(f"zstd -dc {settings['tarball']} | tar -x -C /")
    # As ghanix passes a job's settings: `experimental-features` here must not turn off pynixd's build users.
    await vm.files.write_text("/tmp/extra.conf", "experimental-features = nix-command\n")
    await vm.succeed(
        "/nix/.pynixd/install --trusted-user tester --record-built --extra-conf /tmp/extra.conf", timeout=300
    )
    print("[test] installed")
    if writable := (await vm.succeed("find /nix/store/*-* ! -type l -perm /222 | head -3")).stdout:
        raise AssertionError(f"the tarball put writable paths in the store: {writable}")

    for unit in ("pynixd.service", "pynixd.socket"):
        assert await vm.units.state(unit) == "active", f"{unit} is not active"
    if await vm.proc.count("nix-daemon"):
        raise AssertionError("a nix-daemon runs: pynixd must be the only daemon")

    expr = shlex.quote(expression(settings["python"], settings["system"]))
    out = await as_tester(vm, f"{NIX} build --no-link --print-out-paths --impure --expr {expr}")
    content = (await vm.files.read_text(out)).strip()
    if content != "built":
        raise AssertionError(f"{out} holds {content!r}")
    # Without build users a root daemon builds as root, and the build still succeeds: the lock is the proof.
    assert await vm.files.exists("/nix/var/nix/userpool2/slot-0"), "/nix/var/nix/userpool2/slot-0 is not there"
    print(f"[test] built {out} as an auto-allocated build user")

    # pynixd writes the file as root; the build user must own it, as under Nix's `writeBuilderFile`.
    noted_expr = shlex.quote(pass_as_file(settings["python"], settings["system"]))
    noted = await as_tester(vm, f"{NIX} build --no-link --print-out-paths --impure --expr {noted_expr}")
    note, open_files = (await vm.files.read_text(noted)).splitlines()
    if note != "owned by the build user":
        raise AssertionError(f"{noted} holds the wrong text")
    print("[test] a build chmodded its passAsFile file")
    if int(open_files) != NIX_DAEMON_OPEN_FILES:
        raise AssertionError(f"a build may open {open_files} files; under nix-daemon's unit, {NIX_DAEMON_OPEN_FILES}")
    print("[test] a build may open as many files as under nix-daemon")

    # Signed: a client cannot turn off `require-sigs`, but a trusted one may name the key.
    await as_tester(vm, f"{NIX} key generate-secret --key-name check > /tmp/check.key")
    public = await as_tester(vm, f"{NIX} key convert-secret-to-public < /tmp/check.key")
    await as_tester(vm, f"{NIX} copy --to 'file:///tmp/cache?secret-key=/tmp/check.key' {out}")
    await as_tester(vm, f"{NIX} store delete {out}")
    assert not await vm.files.exists(out), f"{out} is there"
    print("[test] copied to a binary cache and deleted")

    await as_tester(
        vm,
        f"{NIX} build --no-link --impure --expr {expr} --max-jobs 0"
        f" --option substituters file:///tmp/cache --option trusted-public-keys {public}",
    )
    assert await vm.files.exists(out), f"{out} is not there"
    print("[test] substituted it back with no build")

    # Each path that was built, once: the substitution adds none.
    built = (await vm.files.read_text("/nix/var/nix/pynixd-built")).split()
    if sorted(built) != sorted([out, noted]):
        raise AssertionError(f"pynixd noted {built}, and it built {[out, noted]}")
    # The hook is pynixd's alone: in a user's own build it runs as the user, and the build fails.
    if hook := await as_tester(vm, f"{NIX} config show post-build-hook"):
        raise AssertionError(f"a user's own Nix runs {hook} after a build")
    # A stand-in for cachix, which the guest has no network to fetch.
    await vm.files.write_text("/tmp/cachix", '#!/bin/sh\necho "$@" > /tmp/pushed-args\ncat > /tmp/pushed\n', mode=0o755)
    await as_tester(vm, "CACHIX_AUTH_TOKEN=x /nix/.pynixd/push example --exclude pass-as-file --cachix /tmp/cachix")
    pushed = (await vm.files.read_text("/tmp/pushed-args"), await vm.files.read_text("/tmp/pushed"))
    if pushed != ("push example\n", f"{out}\n"):
        raise AssertionError(f"cachix got {pushed}")
    print("[test] pushed what pynixd built, less the excluded path")
    await as_tester(
        vm, f"ln -sfn {noted} result && CACHIX_AUTH_TOKEN=x /nix/.pynixd/push example ./result --cachix /tmp/cachix"
    )
    if (named := await vm.files.read_text("/tmp/pushed")) != f"{noted}\n":
        raise AssertionError(f"cachix got {named!r} for a link to {noted}")
    print("[test] pushed the path that a link names")
    # The reinstall phase checks the same path on the remembered store.
    await vm.files.write_text(FIRST_OUT, f"{out}\n")
