"""What a REAPI action is as a derivation."""

from __future__ import annotations

from reapi_proto import remote_execution_pb2 as re_pb2

from pynixd.reapi.action import named_hashes

CC = "0123456789abcdfghijklmnpqrsvwxyz"
GLIB = "1" * 32
LIBC = "2" * 32


def test_a_command_names_store_paths_anywhere_in_its_text() -> None:
    command = re_pb2.Command(
        arguments=[
            f"/nix/store/{CC}-cc/bin/cc",
            f"-I/nix/store/{GLIB}-glib-2.90-dev/include",
            f"-DPATHS=/nix/store/{GLIB}-glib-2.90=x",
        ],
        environment_variables=[
            re_pb2.Command.EnvironmentVariable(name="CPATH", value=f"/usr/include:/nix/store/{LIBC}-libc")
        ],
    )
    assert named_hashes(command) == {CC, GLIB, LIBC}


def test_a_scrubbed_path_is_no_store_path() -> None:
    scrubbed = "/nix/store/" + "e" * 32 + "-glibc/include"
    command = re_pb2.Command(arguments=["../clang", f"-fmacro-prefix-map=/nix/store/{LIBC}-libc/include={scrubbed}"])
    assert named_hashes(command) == {LIBC}


def test_text_that_is_only_like_a_store_path_names_nothing() -> None:
    command = re_pb2.Command(arguments=["cc", "/nix/store/short-x", f"/elsewhere/{CC}-cc", "/nix/store"])
    assert named_hashes(command) == set()
