"""A central store that builds nothing itself sends every build to a pynixd builder over ssh-ng.

The modes of `tests/modes.toml` with `builds = "ssh-ng"`: a managed store with `max-jobs = 0` (hetztop and
shitbox; nixidae/nixidae#1906), and a bucket store in a directory or on S3 (nixidae/nixidae#1908). Each
store comes from `local_store_for`, the factory a config goes through.

The build reads a path the client added to central, which the builder has never held, so the builder must
fetch it from central: from the bucket's NAR objects for a bucket store.
"""

from __future__ import annotations

import base64
import hashlib
import tempfile
from contextlib import ExitStack, contextmanager
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec, S3BinaryCacheSpec, SSHSubprocessStoreSpec
from pynixd.store import SSHSubprocessStore, local_store_for
from pynixd_store.store_path import StorePath
from tests._conftest import planner
from tests._conftest.nix_config import for_test_store
from tests._conftest.s3_bucket import s3_bucket
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import Iterator

    from pynixd.store.served import ServedLocalStore


class Central(StrEnum):
    MANAGED = "managed"
    BUCKET_DIR = "bucket-dir"
    BUCKET_S3 = "bucket-s3"


async def _nix(*args: str) -> str:
    rc, stdout, _stderr, both = await run_subproc([str(NIX_BIN), *args], verbose=False)
    assert rc == 0, both
    return stdout.strip()


async def _nix_store(*args: str) -> str:
    rc, stdout, _stderr, both = await run_subproc([str(NIX_BIN.with_name("nix-store")), *args], verbose=False)
    assert rc == 0, both
    return stdout.strip()


async def _valid(store: ServedLocalStore, path: str) -> bool:
    return await store.engine.query_path_info(path) is not None


@contextmanager
def _central(
    kind: Central, root: Path, key: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[ServedLocalStore]:
    """Central's local store of *kind*, with no local builder for a bucket."""
    bucket: S3BinaryCacheSpec | LocalBinaryCacheSpec | None = None
    with ExitStack() as stack:
        if kind is Central.BUCKET_DIR:
            bucket = LocalBinaryCacheSpec(path=tmp_path / "cache", secret_key=key)
        elif kind is Central.BUCKET_S3:
            server = stack.enter_context(s3_bucket(monkeypatch, tmp_path / "xdg-cache", buckets=("cache",)))
            bucket = S3BinaryCacheSpec(
                bucket="cache", endpoint=server.endpoint, region="us-east-1", addressing_style="path", secret_key=key
            )
        yield local_store_for(
            make_test_spec(
                store_id="local",
                store_path=root,
                no_probe=True,
                managed=True,
                nix_config=for_test_store(substituters=()),
                bucket=bucket,
            )
        )


@pytest.mark.parametrize("kind", list(Central))
async def test_central_builds_on_its_builder_from_an_input_only_central_holds(
    kind: Central, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = tmp_path / "central.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "central"))  # noqa: ASYNC240 -- test setup
    ssh_key = asyncssh.generate_private_key("ssh-ed25519")
    admin_keys = tmp_path / "admin_keys"
    admin_keys.write_bytes(ssh_key.export_public_key())  # noqa: ASYNC240 -- test setup
    text = f"only central holds this, {tmp_path.name}"
    source = tmp_path / "input.txt"
    source.write_text(f"{text}\n")  # noqa: ASYNC240 -- test setup
    builder_spec = make_test_spec(
        store_id="b-local", store_path=tmp_path / "builder", no_probe=True, nix_config=for_test_store(substituters=())
    )
    builder_store = local_store_for(builder_spec)
    central_root = tmp_path / "central"
    async with Server(
        stores={StoreId("local"): builder_store},
        ssh_port=0,
        http_port=None,
        ssh_admin_keys=[admin_keys],
    ) as builder:
        remote = SSHSubprocessStore(
            SSHSubprocessStoreSpec(
                store_id=StoreId("builder-b"),
                host="127.0.0.1",
                port=builder.port,
                username=builder.username,
                client_keys=[ssh_key],
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
            )
        )
        with (
            _central(kind, central_root, key, tmp_path, monkeypatch) as central,
            # Not `tmp_path`: a unix socket path holds at most 107 bytes.
            tempfile.TemporaryDirectory(prefix="pynixd-central-") as directory,
        ):
            sock = Path(directory) / "sock"
            async with Server(
                stores={StoreId("local"): central, StoreId("builder-b"): remote},
                unix_path=sock,
                ssh_port=None,
                http_port=None,
            ):
                uri = f"unix://{sock}"
                added = await _nix("store", "add", "--store", uri, str(source))
                held_before = await _valid(builder_store, added)
                graph = (
                    f'let input = builtins.storePath "{added}"; '
                    'dep = derivation { name = "central-dep"; system = builtins.currentSystem; builder = "/bin/sh"; '
                    f'args = [ "-c" "echo {tmp_path.name} > $out" ]; }}; '
                    'top = derivation { name = "central-top"; system = builtins.currentSystem; builder = "/bin/sh"; '
                    'args = [ "-c" "read line < ${input}; echo \\"$line ${input} ${dep}\\" > $out" ]; }; in '
                )
                build = ["build", "--store", uri, "--max-jobs", "0", "--no-link", "--print-out-paths", "--impure"]
                top = await _nix(*build, "--expr", f"{graph} top")
                dep = await _nix("eval", "--store", uri, "--raw", "--impure", "--expr", f"{graph} dep.outPath")
                references = await _nix_store("--query", "--references", "--store", uri, top)
                # From the store: a Nix client reads a unix:// store's NAR from this machine's disk.
                nar = b"".join([piece async for piece in central.nar_pieces(StorePath(path=top))])
                built_there = (await _valid(builder_store, added), await _valid(builder_store, top))
    assert held_before is False
    assert built_there == (True, True)
    assert set(references.split()) == {added, dep}
    assert f"{text} {added} {dep}\n".encode() in nar
    if kind is not Central.MANAGED:
        assert not any((central_root / "nix" / "store").glob("*-*"))


@pytest.mark.parametrize("kind", list(Central))
async def test_planners_at_once_on_central_s_builder_reach_central_whole(
    kind: Central, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """sg1's planners: central sends each to its builder, which adds a chain of `.drv` files that central pulls back.

    `tests/_conftest/planner.py`. Only the builder offers `recursive-nix`, so central builds none of them.
    """
    key = tmp_path / "central.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "central"))  # noqa: ASYNC240 -- test setup
    ssh_key = asyncssh.generate_private_key("ssh-ed25519")
    admin_keys = tmp_path / "admin_keys"
    admin_keys.write_bytes(ssh_key.export_public_key())  # noqa: ASYNC240 -- test setup
    builder_store = local_store_for(
        make_test_spec(
            store_id="b-local",
            store_path=tmp_path / "builder",
            no_probe=True,
            nix_config=for_test_store(substituters=(), experimental_features=("recursive-nix",)),
        )
    )
    nix = str(Path(*Path(NIX_BIN).resolve().parts[:4]))
    async with Server(
        stores={StoreId("local"): builder_store}, ssh_port=0, http_port=None, ssh_admin_keys=[admin_keys]
    ) as builder:
        remote = SSHSubprocessStore(
            SSHSubprocessStoreSpec(
                store_id=StoreId("builder-b"),
                host="127.0.0.1",
                port=builder.port,
                username=builder.username,
                client_keys=[ssh_key],
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
            )
        )
        with (
            _central(kind, tmp_path / "central", key, tmp_path, monkeypatch) as central,
            tempfile.TemporaryDirectory(prefix="pynixd-central-") as directory,
        ):
            sock = Path(directory) / "sock"
            async with Server(
                stores={StoreId("local"): central, StoreId("builder-b"): remote},
                unix_path=sock,
                ssh_port=None,
                http_port=None,
            ):
                uri = f"unix://{sock}"
                await _nix("copy", "--no-check-sigs", "--to", uri, nix)
                closures: dict[str, list[str]] = {}

                async def plan(name: str) -> None:
                    build = ["build", "--store", uri, "--max-jobs", "0", "--no-link", "--print-out-paths", "--impure"]
                    out = await _nix(*build, "--expr", planner.expression(name, nix))
                    # The output names the last `.drv` it added, so it refers to it, and central holds the chain.
                    closures[name] = (await _nix_store("--query", "--requisites", "--store", uri, out)).split()

                async with anyio.create_task_group() as tg:
                    for i in range(planner.PLANNERS):
                        tg.start_soon(plan, f"central-plan{i}")
    assert len(closures) == planner.PLANNERS
    for name, closure in sorted(closures.items()):
        chain = [path for path in closure if f"-{name}-" in path and path.endswith(".drv")]
        assert len(chain) == planner.LENGTH, (name, len(chain))
        assert any(path.endswith(f"-{name}-{planner.LENGTH}.drv") for path in chain), name


_FOD_TEXT = "fixed\n"
_FOD_HASH = "sha256-" + base64.b64encode(hashlib.sha256(_FOD_TEXT.encode()).digest()).decode()


class Shape(StrEnum):
    """A kind of derivation a client sends, and the text its output holds."""

    FIXED = "fixed-output"
    STRUCTURED = "structured-attrs"
    FLOATING = "floating-ca"


_SHAPES: dict[Shape, tuple[str, str]] = {
    Shape.FIXED: (
        f'outputHashMode = "flat"; outputHashAlgo = "sha256"; outputHash = "{_FOD_HASH}";'
        ' args = [ "-c" "echo fixed > $out" ];',
        _FOD_TEXT,
    ),
    # Busybox `sh` reads no `declare`: the builder copies the attributes' JSON file out.
    Shape.STRUCTURED: (
        '__structuredAttrs = true; greeting = "hello"; args = [ "-c" \'\'while IFS= read -r l || [ -n "$l" ];'
        ' do printf \'%s\\n\' "$l"; done < "$NIX_ATTRS_JSON_FILE" > ${builtins.placeholder "out"}\'\' ];',
        '"greeting":"hello"',
    ),
    Shape.FLOATING: (
        '__contentAddressed = true; outputHashMode = "recursive"; outputHashAlgo = "sha256";'
        ' args = [ "-c" "echo floating > $out" ];',
        "floating\n",
    ),
}


@pytest.mark.parametrize("shape", list(Shape))
async def test_central_s_builder_builds_each_shape_of_derivation(shape: Shape, tmp_path: Path) -> None:
    """A fixed-output, a structured-attrs and a floating content-addressed build go to the ssh builder and back."""
    ssh_key = asyncssh.generate_private_key("ssh-ed25519")
    admin_keys = tmp_path / "admin_keys"
    admin_keys.write_bytes(ssh_key.export_public_key())  # noqa: ASYNC240 -- test setup
    features = ("ca-derivations",)
    builder_store = local_store_for(
        make_test_spec(
            store_id="b-local",
            store_path=tmp_path / "builder",
            no_probe=True,
            nix_config=for_test_store(substituters=(), experimental_features=features),
        )
    )
    attrs, said = _SHAPES[shape]
    expression = (
        f'derivation {{ name = "central-{shape}-{tmp_path.name}"; system = builtins.currentSystem;'
        f' builder = "/bin/sh"; {attrs} }}'
    )
    central = local_store_for(
        make_test_spec(
            store_id="local",
            store_path=tmp_path / "central",
            no_probe=True,
            managed=True,
            nix_config=for_test_store(substituters=(), experimental_features=features),
        )
    )
    async with Server(
        stores={StoreId("local"): builder_store}, ssh_port=0, http_port=None, ssh_admin_keys=[admin_keys]
    ) as builder:
        remote = SSHSubprocessStore(
            SSHSubprocessStoreSpec(
                store_id=StoreId("builder-b"),
                host="127.0.0.1",
                port=builder.port,
                username=builder.username,
                client_keys=[ssh_key],
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
            )
        )
        with tempfile.TemporaryDirectory(prefix="pynixd-central-") as directory:
            sock = Path(directory) / "sock"
            async with Server(
                stores={StoreId("local"): central, StoreId("builder-b"): remote},
                unix_path=sock,
                ssh_port=None,
                http_port=None,
            ):
                uri = f"unix://{sock}"
                build = ["build", "--store", uri, "--max-jobs", "0", "--no-link", "--print-out-paths", "--impure"]
                out = await _nix("--extra-experimental-features", "ca-derivations", *build, "--expr", expression)
                # From the store: a Nix client reads a unix:// store's file from this machine's disk.
                text = b"".join([piece async for piece in central.nar_pieces(StorePath(path=out))]).decode()
                built_there = await _valid(builder_store, out)
    assert built_there, shape
    assert said.strip() in text, (shape, text)
