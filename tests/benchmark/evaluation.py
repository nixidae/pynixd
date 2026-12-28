"""What each daemon adds to an evaluation: 500 trivial derivations, new and then again (nixidae/nixidae#1080).

Any Python 3.14, from pynixd/: `python tests/benchmark/evaluation.py [--beside N] SOCKET...`. The daemons take turns,
so a slow minute of the host lands on every one. An evaluation again is the common case: each derivation is already in
the store, and the client still sends one AddToStore for each and waits for the answer. With `--beside N`, N more
clients evaluate through the same daemon all the time: one client alone does not show what a busy daemon costs it.
The derivations are never built, and the collector takes them.
"""

from __future__ import annotations

import argparse
import contextlib
import os
import statistics
import subprocess
import threading
import time
import uuid
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Iterator

COUNT: Final = 500
AGAIN: Final = 5
EXPRESSION: Final = """
{ nonce, count }:
builtins.concatStringsSep "" (builtins.genList (i: builtins.substring 0 1 (derivation {
  name = "evaluation-benchmark-${toString i}";
  system = "x86_64-linux";
  builder = "/bin/sh";
  args = [ "-c" "echo ${nonce} > $out" ];
}).drvPath) count)
"""


def evaluate(socket: str, nonce: str, count: int) -> float:
    command = [
        *("nix-instantiate", "--eval", "--read-write-mode", "--expr", EXPRESSION),
        *("--argstr", "nonce", nonce, "--arg", "count", str(count)),
    ]
    started = time.monotonic()
    subprocess.run(command, check=True, capture_output=True, env={**os.environ, "NIX_REMOTE": f"unix://{socket}"})
    return time.monotonic() - started


@contextlib.contextmanager
def clients(count: int, socket: str, nonce: str) -> Iterator[None]:
    """*count* clients that evaluate through *socket* until the block ends."""
    ended = threading.Event()

    def run() -> None:
        while not ended.is_set():
            evaluate(socket, nonce, COUNT)

    threads = [threading.Thread(target=run) for _ in range(count)]
    for thread in threads:
        thread.start()
    try:
        yield
    finally:
        ended.set()
        for thread in threads:
            thread.join()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("sockets", nargs="+")
    parser.add_argument("--beside", type=int, default=0)
    options = parser.parse_args()
    sockets: list[str] = options.sockets
    # A nonce per daemon: two sockets may serve one store.
    nonces = {socket: uuid.uuid4().hex for socket in sockets}
    new = {socket: evaluate(socket, nonces[socket], COUNT) for socket in sockets}
    empty: dict[str, list[float]] = {socket: [] for socket in sockets}
    again: dict[str, list[float]] = {socket: [] for socket in sockets}
    for _ in range(AGAIN):
        for socket in sockets:
            with clients(options.beside, socket, nonces[socket]):
                empty[socket].append(evaluate(socket, nonces[socket], 0))
                again[socket].append(evaluate(socket, nonces[socket], COUNT))
    for socket in sockets:
        start = statistics.median(empty[socket])
        each = [(took - start) / COUNT * 1000 for took in (new[socket], statistics.median(again[socket]))]
        print(f"{socket}: ms per derivation: new {each[0]:.2f}, again {each[1]:.2f}   load {os.getloadavg()[0]:.0f}")


if __name__ == "__main__":
    main()
