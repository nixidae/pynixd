"""Copy a sample of a REAPI server's actions, with every blob they read, for `reapi_replay.py`.

Usage, with pynixd's own interpreter: `reapi_record.py <state dir> <record dir> --count N`. The record holds `actions`,
a line of `<sha256> <size>` each, and `cas/<sha256>`.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from reapi_proto import remote_execution_pb2 as re_pb2


def _take(state: Path, record: Path, digest: re_pb2.Digest) -> bytes:
    data = (state / "cas" / digest.hash[:2] / digest.hash).read_bytes() if digest.size_bytes else b""
    target = record / "cas" / digest.hash
    if not target.exists():
        target.write_bytes(data)
    return data


def _take_tree(state: Path, record: Path, digest: re_pb2.Digest, seen: set[str]) -> None:
    if digest.hash in seen:
        return
    seen.add(digest.hash)
    directory = re_pb2.Directory.FromString(_take(state, record, digest))
    for node in directory.files:
        if node.digest.hash not in seen:
            seen.add(node.digest.hash)
            _take(state, record, node.digest)
    for child in directory.directories:
        _take_tree(state, record, child.digest, seen)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("state", type=Path)
    parser.add_argument("record", type=Path)
    parser.add_argument("--count", type=int, required=True)
    options = parser.parse_args()
    state: Path = options.state
    record: Path = options.record
    (record / "cas").mkdir(parents=True)
    seen: set[str] = set()
    lines = []
    # A digest's order has nothing to do with the sources', so a prefix is a fair sample.
    for name in sorted(os.listdir(state / "ac")):
        for sha256 in sorted(os.listdir(state / "ac" / name)):
            path = state / "cas" / name / sha256
            lines.append((sha256, path.stat().st_size))
    for sha256, size in lines[: options.count]:
        action = re_pb2.Action.FromString(_take(state, record, re_pb2.Digest(hash=sha256, size_bytes=size)))
        _take(state, record, action.command_digest)
        _take_tree(state, record, action.input_root_digest, seen)
    (record / "actions").write_text("".join(f"{sha256} {size}\n" for sha256, size in lines[: options.count]))
    print(f"{len(lines[: options.count])} of {len(lines)} actions, {len(os.listdir(record / 'cas'))} blobs")


if __name__ == "__main__":
    main()
