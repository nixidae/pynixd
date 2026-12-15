"""`CacheSource` over a signed binary cache this file writes, in a directory (`file://`) and in an S3 bucket
(`s3://`, moto checking each signature), with each compression Nix writes."""

from __future__ import annotations

import bz2
import contextlib
import hashlib
import io
import json
import lzma
import urllib.request
from typing import TYPE_CHECKING, Final

import botocore.session
import pytest
import zstandard
from moto import settings as moto_settings
from moto.core.authorization import ActionAuthenticatorMixin
from moto.server import ThreadedMotoServer

from pynixd_fuse.fs import trusted
from pynixd_fuse.source import STORE_DIR, open_cache
from pynixd_fuse.tree import Kind, parse_listing
from pynixd_fuse.verify import Verifier
from pynixd_store.nar_fs import dump_path
from pynixd_store.nar_info import parse_nar_info
from pynixd_store.signing import PublicKey, SecretKey, sign_path_info
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping
    from pathlib import Path

    from pynixd_fuse.source import CacheSource

pytestmark = pytest.mark.anyio

KEY: Final = SecretKey.generate("test-1")
BASE: Final = "1" * 32 + "-demo"
LISTING: Final = json.dumps(
    {
        "version": 1,
        "root": {
            "type": "directory",
            "entries": {
                "bin": {"type": "directory", "entries": {"demo": {"type": "regular", "executable": True, "size": 5}}},
                "lib": {"type": "symlink", "target": "bin"},
            },
        },
    }
).encode()
EXTENSIONS: Final = {"none": "", "xz": ".xz", "bzip2": ".bz2", "zstd": ".zst"}


def _compress(nar: bytes, compression: str) -> bytes:
    match compression:
        case "xz":
            return lzma.compress(nar)
        case "bzip2":
            return bz2.compress(nar)
        case "zstd":
            # Two frames, as Nix's `ZstdMultiFrameCompressionSink` writes a large NAR.
            half = len(nar) // 2
            c = zstandard.ZstdCompressor()
            return c.compress(nar[:half]) + c.compress(nar[half:])
        case _:
            return nar


def cache_files(tree: Path, compression: str) -> dict[str, bytes]:
    """The files of a binary cache that holds *tree* as `BASE`, signed by `KEY`."""
    (tree / "bin").mkdir(parents=True)
    (tree / "bin" / "demo").write_bytes(b"hello")
    (tree / "bin" / "demo").chmod(0o755)
    (tree / "lib").symlink_to("bin")
    nar = b"".join(dump_path(tree))
    data = _compress(nar, compression)
    url = f"nar/{BASE[:32]}.nar{EXTENSIONS[compression]}"
    text = (
        f"StorePath: {STORE_DIR}/{BASE}\nURL: {url}\nCompression: {compression}\n"
        f"FileHash: sha256:{nix32_encode(hashlib.sha256(data).digest())}\nFileSize: {len(data)}\n"
        f"NarHash: sha256:{nix32_encode(hashlib.sha256(nar).digest())}\nNarSize: {len(nar)}\nReferences: \n"
    )
    signature = sign_path_info(KEY, parse_nar_info(text, STORE_DIR, "test").path_info())
    return {
        "nix-cache-info": f"StoreDir: {STORE_DIR}\nWantMassQuery: 1\nPriority: 40\n".encode(),
        f"{BASE[:32]}.narinfo": f"{text}Sig: {signature}\n".encode(),
        f"{BASE[:32]}.ls": LISTING,
        url: data,
    }


@contextlib.contextmanager
def _s3(monkeypatch: pytest.MonkeyPatch, files: Mapping[str, bytes]) -> Iterator[str]:
    """An S3 server that refuses an unsigned request, with *files* in bucket `cache`: the cache's URL.

    moto checks signatures once its first requests are spent: those make the user and its key.
    """
    monkeypatch.setattr(moto_settings, "INITIAL_NO_AUTH_ACTION_COUNT", 3)
    monkeypatch.setattr(ActionAuthenticatorMixin, "request_count", 0)
    for name, value in {
        "AWS_ACCESS_KEY_ID": "bootstrap",
        "AWS_SECRET_ACCESS_KEY": "bootstrap",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CONFIG_FILE": "/dev/null",
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
    }.items():
        monkeypatch.setenv(name, value)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    # moto's accounts live in the process, past the server.
    reset = urllib.request.Request(f"{endpoint}/moto-api/reset", method="POST")
    try:
        urllib.request.urlopen(reset).close()  # noqa: S310 -- the test's own loopback server
        iam = botocore.session.get_session().create_client("iam", endpoint_url=endpoint, region_name="us-east-1")
        iam.create_user(UserName="cache")
        statement = {"Effect": "Allow", "Action": ["s3:*"], "Resource": "*"}
        policy = json.dumps({"Version": "2012-10-17", "Statement": [statement]})
        iam.put_user_policy(UserName="cache", PolicyName="cache", PolicyDocument=policy)
        key = iam.create_access_key(UserName="cache")["AccessKey"]
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", key["AccessKeyId"])
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", key["SecretAccessKey"])
        s3 = botocore.session.get_session().create_client("s3", endpoint_url=endpoint, region_name="us-east-1")
        s3.create_bucket(Bucket="cache")
        for name, data in files.items():
            s3.put_object(Bucket="cache", Key=name, Body=data)
        yield f"s3://cache?endpoint={endpoint}&region=us-east-1"
    finally:
        urllib.request.urlopen(reset).close()  # noqa: S310 -- as above
        server.stop()


@contextlib.contextmanager
def _directory(at: Path, files: Mapping[str, bytes]) -> Iterator[str]:
    for name, data in files.items():
        (at / name).parent.mkdir(parents=True, exist_ok=True)
        (at / name).write_bytes(data)
    yield f"file://{at}"


async def _read(source: CacheSource) -> tuple[bytes, list[str]]:
    info = await source.nar_info(BASE[:32])
    assert info is not None
    assert trusted(info, {"test-1": PublicKey.parse(KEY.public_key_string())}, source.store_dir)
    listing = await source.listing(info)
    assert listing is not None
    out = io.BytesIO()
    verifier = Verifier(info, out)
    async with contextlib.aclosing(source.nar(info)) as pieces:
        async for piece in pieces:
            verifier.feed(piece)
    nodes = verifier.finish(parse_listing(listing))
    demo = nodes[2]
    assert demo.kind is Kind.REGULAR
    assert demo.nar_offset is not None
    nar = out.getvalue()
    return nar[demo.nar_offset : demo.nar_offset + demo.size], [node.target.decode() for node in nodes if node.target]


@pytest.mark.parametrize("compression", sorted(EXTENSIONS))
@pytest.mark.parametrize("kind", ["file", "s3"])
async def test_reads_a_signed_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str, compression: str
) -> None:
    files = cache_files(tmp_path / "tree", compression)
    where = _s3(monkeypatch, files) if kind == "s3" else _directory(tmp_path / "cache", files)
    with where as url:
        async with open_cache(url) as source:
            assert await _read(source) == (b"hello", ["bin"])
            assert await source.nar_info("2" * 32) is None
