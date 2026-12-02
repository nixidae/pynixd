"""The builder of a `reapi` derivation that speaks the protocol itself: what the server does with each field.

Each case prints one line. A case that fails fails the build.
"""

from __future__ import annotations

import dataclasses
import hashlib
import os
import sys
import traceback
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import anyio
from google.longrunning import operations_pb2
from google.rpc import error_details_pb2
from grpclib.client import Channel
from grpclib.const import Status
from grpclib.exceptions import GRPCError
from reapi_proto import bytestream_grpc, bytestream_pb2, remote_execution_grpc, remote_execution_pb2 as re_pb2

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

type Tree = Mapping[str, bytes | str | Tree | Executable]
"""A file, a symlink, a directory or an executable file, by name."""


@dataclasses.dataclass(frozen=True, slots=True)
class Executable:
    data: bytes


SHELL: Final = os.environ["SHELL_PROGRAM"]
PATH: Final = os.environ["TOOLS_PATH"]


def digest_of(data: bytes) -> re_pb2.Digest:
    return re_pb2.Digest(hash=hashlib.sha256(data).hexdigest(), size_bytes=len(data))


class Client:
    def __init__(self, channel: Channel) -> None:
        self.cas = remote_execution_grpc.ContentAddressableStorageStub(channel)
        self.cache = remote_execution_grpc.ActionCacheStub(channel)
        self.execution = remote_execution_grpc.ExecutionStub(channel)
        self.stream = bytestream_grpc.ByteStreamStub(channel)

    async def put(self, data: bytes) -> re_pb2.Digest:
        digest = digest_of(data)
        request = re_pb2.BatchUpdateBlobsRequest(
            requests=[re_pb2.BatchUpdateBlobsRequest.Request(digest=digest, data=data)]
        )
        answer = await self.cas.BatchUpdateBlobs(request)
        equal(answer.responses[0].status.code, 0)
        return digest

    async def get(self, digest: re_pb2.Digest) -> bytes:
        answer = await self.cas.BatchReadBlobs(re_pb2.BatchReadBlobsRequest(digests=[digest]))
        equal(answer.responses[0].status.code, 0)
        data: bytes = answer.responses[0].data
        equal(digest_of(data), digest)
        return data

    async def tree(self, tree: Tree) -> re_pb2.Digest:
        message = re_pb2.Directory()
        for name, node in sorted(tree.items()):
            match node:
                case bytes():
                    message.files.add(name=name, digest=await self.put(node))
                case Executable():
                    message.files.add(name=name, digest=await self.put(node.data), is_executable=True)
                case str():
                    message.symlinks.add(name=name, target=node)
                case _:
                    message.directories.add(name=name, digest=await self.tree(node))
        return await self.put(message.SerializeToString(deterministic=True))

    async def action(
        self,
        script: str,
        *,
        tree: Tree | None = None,
        command: re_pb2.Command | None = None,
        **fields: Any,  # of `Action`, which the generated types check only by keyword
    ) -> re_pb2.Digest:
        command = command or re_pb2.Command()
        if not command.arguments:
            command.arguments.extend([SHELL, "-c", script])
            command.environment_variables.add(name="PATH", value=PATH)
        action = re_pb2.Action(
            command_digest=await self.put(command.SerializeToString(deterministic=True)),
            input_root_digest=await self.tree(tree or {}),
            **fields,
        )
        return await self.put(action.SerializeToString(deterministic=True))

    async def execute(self, action: re_pb2.Digest, *, skip: bool = False) -> re_pb2.ExecuteResponse:
        operations: list[operations_pb2.Operation] = []
        async with self.execution.Execute.open() as stream:
            await stream.send_message(re_pb2.ExecuteRequest(action_digest=action, skip_cache_lookup=skip), end=True)
            operations.extend([operation async for operation in stream])
        if not operations or not operations[-1].done:
            raise AssertionError(f"no done operation: {operations}")
        response = re_pb2.ExecuteResponse()
        operations[-1].response.Unpack(response)
        return response

    async def run(self, script: str, *, code: int = 0, **more: Any) -> re_pb2.ActionResult:
        response = await self.execute(await self.action(script, **more))
        if response.result.exit_code != code:
            raise AssertionError(f"exit {response.result.exit_code}: {response.result.stderr_raw!r}")
        return response.result


def equal(got: object, wanted: object) -> None:
    if got != wanted:
        raise AssertionError(f"{got!r}, not {wanted!r}")


def paths(*names: str, **fields: Any) -> re_pb2.Command:
    return re_pb2.Command(output_paths=names, **fields)


async def refused(code: Status, call: Awaitable[object]) -> GRPCError:
    try:
        await call
    except GRPCError as error:
        if error.status is not code:
            raise AssertionError(f"{error.status}: {error.message}, not {code}") from error
        return error
    raise AssertionError(f"not refused with {code}")


# ── Inputs ──────────────────────────────────────────────────────


async def input_files_are_files(client: Client) -> None:
    tree = {"a": b"one", "x": Executable(b"#!/bin/sh\necho ran"), "d": {"b": b"two", "e": {}}}
    result = await client.run(
        "[ -f a ] && [ ! -L a ] && [ ! -x a ] && [ -x x ] && [ -d d/e ] && cp -r d copy && cat a d/b && ./x",
        tree=tree,
        command=paths("copy"),
    )
    equal(result.stdout_raw, b"onetworan\n")
    shape = re_pb2.Tree.FromString(await client.get(result.output_directories[0].tree_digest)).root
    equal([node.name for node in shape.files], ["b"])
    equal(len(shape.symlinks), 0)


async def input_symlinks(client: Client) -> None:
    tree = {"a": b"one", "link": "a", "up": "d/b", "d": {"b": b"two", "back": "../a", "gone": "nowhere"}}
    result = await client.run("readlink link up d/back d/gone; cat link up d/back; [ ! -e d/gone ]", tree=tree)
    equal(result.stdout_raw, b"a\nd/b\n../a\nnowhere\nonetwoone")


async def a_file_names_a_store_path(client: Client) -> None:
    """Nothing but the files name what `kept` is."""
    kept, unseen = os.environ["KEPT"], "/nix/store/" + "0" * 32 + "-unseen"
    tree = {"args": f"{kept}\n{unseen}\n".encode(), "link": kept}
    script = "read kept < args; cat $kept; cat link; while read path; do [ -e $path ] || echo no; done < args"
    result = await client.run(script, tree=tree)
    equal(result.stdout_raw, b"kept\nkept\nno\n")
    of = {data.type_url: data.value.decode() for data in result.execution_metadata.auxiliary_metadata}
    equal(of["type.pynixd/absent-store-paths"], "0" * 32)
    if Path(kept).name[:32] not in of["type.pynixd/named-store-paths"]:
        raise AssertionError(of)


async def an_entry_has_one_name(client: Client) -> None:
    digest = await client.put(b"x")
    root = re_pb2.Directory(
        files=[re_pb2.FileNode(name="a", digest=digest)], symlinks=[re_pb2.SymlinkNode(name="a", target="b")]
    )
    action = re_pb2.Action(
        command_digest=await client.put(re_pb2.Command(arguments=[SHELL]).SerializeToString()),
        input_root_digest=await client.put(root.SerializeToString()),
    )
    await refused(Status.INVALID_ARGUMENT, client.execute(await client.put(action.SerializeToString())))


async def a_name_stays_in_the_root(client: Client) -> None:
    await refused(Status.INVALID_ARGUMENT, client.run("true", tree={"..": b"x"}))
    await refused(Status.INVALID_ARGUMENT, client.run("true", command=paths("../x")))
    await refused(Status.INVALID_ARGUMENT, client.run("true", command=paths("/x")))


async def times_are_constant(client: Client) -> None:
    result = await client.run("stat -c %Y a d d/b", tree={"a": b"one", "d": {"b": b"two"}})
    equal(result.stdout_raw, b"1\n1\n1\n")


# ── The command ─────────────────────────────────────────────────


async def the_environment_is_the_commands(client: Client) -> None:
    command = re_pb2.Command(arguments=[f"{PATH}/env"])
    command.environment_variables.add(name="ONE", value="1=x")
    equal((await client.run("", command=command)).stdout_raw, b"ONE=1=x\n")


async def a_bare_program_is_found_in_the_path(client: Client) -> None:
    command = re_pb2.Command(arguments=["echo", "hi"])
    command.environment_variables.add(name="PATH", value=f"/nowhere:{PATH}")
    equal((await client.run("", command=command)).stdout_raw, b"hi\n")
    shell = re_pb2.Command(arguments=["sh", "-c", "echo no PATH"])
    equal((await client.run("", command=shell)).stdout_raw, b"no PATH\n")
    bare = re_pb2.Command(arguments=["no-such-program"])
    bare.environment_variables.add(name="PATH", value=PATH)
    await client.run("", command=bare, code=127)


async def a_relative_program_is_in_the_working_directory(client: Client) -> None:
    command = re_pb2.Command(arguments=["./x"], working_directory="w")
    tree = {"w": {"x": Executable(f"#!{SHELL}\necho w".encode())}}
    command.environment_variables.add(name="PATH", value=PATH)
    equal((await client.run("", command=command, tree=tree)).stdout_raw, b"w\n")


async def the_working_directory(client: Client) -> None:
    command = paths("out/y", "../z", working_directory="w")
    result = await client.run(
        "[ -d out ]; pwd | grep -q '/w$' && echo y > out/y; cat v > ../z", tree={"w": {"v": b"v"}}, command=command
    )
    equal({file.path: await client.get(file.digest) for file in result.output_files}, {"out/y": b"y\n", "../z": b"v"})


async def a_failure_has_outputs_and_runs_again(client: Client) -> None:
    script = "date +%N > a; date +%N; echo bad >&2; exit 3"
    one = await client.run(script, command=paths("a"), code=3)
    equal((one.stderr_raw, await client.get(one.output_files[0].digest) != b""), (b"bad\n", True))
    two = await client.run(script, command=paths("a"), code=3)
    if one.stdout_raw == two.stdout_raw:
        raise AssertionError("a failure was kept")
    await refused(
        Status.NOT_FOUND,
        client.cache.GetActionResult(
            re_pb2.GetActionResultRequest(action_digest=await client.action(script, command=paths("a")))
        ),
    )


async def a_signal_is_an_exit_code(client: Client) -> None:
    await client.run("kill -SEGV $$", code=139)


async def a_timeout_ends_the_command(client: Client) -> None:
    action = await client.action("echo started; echo x > a; sleep 60", command=paths("a"), timeout={"seconds": 1})
    response = await client.execute(action)
    equal((response.status.code, response.result.stdout_raw), (Status.DEADLINE_EXCEEDED.value, b"started\n"))
    equal([file.path for file in response.result.output_files], ["a"])
    action = await client.action("echo quick", timeout={"seconds": 60})
    equal((await client.execute(action)).result.stdout_raw, b"quick\n")


async def a_platform_that_is_not_this_one_is_refused(client: Client) -> None:
    def platform(**properties: str) -> re_pb2.Platform:
        return re_pb2.Platform(
            properties=[re_pb2.Platform.Property(name=name, value=value) for name, value in properties.items()]
        )

    await client.run("true", platform=platform(OSFamily="Linux"))
    for wrong in (platform(OSFamily="windows"), platform(**{"container-image": "docker://x"})):
        await refused(Status.INVALID_ARGUMENT, client.run("true", platform=wrong))
    await refused(
        Status.INVALID_ARGUMENT, client.run("true", command=re_pb2.Command(platform=platform(OSFamily="macos")))
    )


# ── Outputs ─────────────────────────────────────────────────────


async def output_kinds(client: Client) -> None:
    result = await client.run(
        "echo f > f; echo x > x; chmod +x x; ln -s f l; ln -s gone m; mkdir -p d/e/g d/h; echo i > d/e/i; ln -s ../f d/j; "
        "echo k > d/k; chmod +x d/k; cp -r d/e d/h/e",
        command=paths("d", "f", "l", "m", "none", "x"),
    )
    equal([(file.path, file.is_executable) for file in result.output_files], [("f", False), ("x", True)])
    equal([(link.path, link.target) for link in result.output_symlinks], [("l", "f"), ("m", "gone")])
    equal([directory.path for directory in result.output_directories], ["d"])
    output = result.output_directories[0]
    equal(output.HasField("root_directory_digest"), False)
    data = await client.get(output.tree_digest)
    equal(data[0], 0x0A)
    tree = re_pb2.Tree.FromString(data)
    by_digest = {digest_of(child.SerializeToString(deterministic=True)).hash: child for child in tree.children}
    equal(len(by_digest), len(tree.children))
    equal([(node.name, node.is_executable) for node in tree.root.files], [("k", True)])
    equal([(node.name, node.target) for node in tree.root.symlinks], [("j", "../f")])
    equal([node.name for node in tree.root.directories], ["e", "h"])
    inner = by_digest[tree.root.directories[0].digest.hash]
    equal(([node.name for node in inner.files], [node.name for node in inner.directories]), (["i"], ["g"]))
    equal(await client.get(inner.files[0].digest), b"i\n")
    for index, child in enumerate(tree.children):
        for node in child.directories:
            if [digest_of(c.SerializeToString(deterministic=True)).hash for c in tree.children].index(
                node.digest.hash
            ) <= index:
                raise AssertionError("a child before its parent")


async def output_directories_as_directories(client: Client) -> None:
    command = paths("d", output_directory_format=re_pb2.Command.TREE_AND_DIRECTORY)
    result = await client.run("mkdir -p d/e; echo f > d/e/f", command=command)
    output = result.output_directories[0]
    tree = re_pb2.Tree.FromString(await client.get(output.tree_digest))
    equal(re_pb2.Directory.FromString(await client.get(output.root_directory_digest)), tree.root)
    pages = await client.cas.GetTree(re_pb2.GetTreeRequest(root_digest=output.root_directory_digest))
    equal([directory for page in pages for directory in page.directories], [tree.root, *tree.children])


async def the_old_output_fields(client: Client) -> None:
    command = re_pb2.Command(output_files=["f", "l"], output_directories=["d", "m"])
    result = await client.run("echo f > f; ln -s f l; mkdir d; ln -s d m", command=command)
    equal([file.path for file in result.output_files], ["f"])
    equal([directory.path for directory in result.output_directories], ["d"])
    equal([link.path for link in result.output_file_symlinks], ["l"])
    equal([link.path for link in result.output_directory_symlinks], ["m"])


async def an_empty_file_and_an_empty_directory(client: Client) -> None:
    result = await client.run("touch f; mkdir d", command=paths("d", "f"))
    equal(result.output_files[0].digest, digest_of(b""))
    equal(await client.get(result.output_files[0].digest), b"")
    equal(re_pb2.Tree.FromString(await client.get(result.output_directories[0].tree_digest)).root, re_pb2.Directory())


async def a_large_stdout_is_a_blob(client: Client) -> None:
    result = await client.run("head -c 200000 /dev/zero; head -c 100 /dev/zero >&2")
    equal((result.stdout_raw, result.stdout_digest, result.stderr_raw), (b"", digest_of(bytes(200000)), bytes(100)))


# ── The cache ───────────────────────────────────────────────────


async def a_result_is_kept(client: Client) -> None:
    action = await client.action("date +%N")
    request = re_pb2.GetActionResultRequest(action_digest=action)
    await refused(Status.NOT_FOUND, client.cache.GetActionResult(request))
    one = await client.execute(action)
    two = await client.execute(action)
    equal((one.cached_result, two.cached_result, two.result.stdout_raw), (False, True, one.result.stdout_raw))
    equal((await client.cache.GetActionResult(request)).stdout_raw, one.result.stdout_raw)
    again = await client.execute(action, skip=True)
    if again.cached_result or again.result.stdout_raw == one.result.stdout_raw:
        raise AssertionError("skip_cache_lookup did not run it")


async def a_client_cannot_write_the_cache(client: Client) -> None:
    request = re_pb2.UpdateActionResultRequest(action_digest=digest_of(b"x"), action_result=re_pb2.ActionResult())
    await refused(Status.UNIMPLEMENTED, client.cache.UpdateActionResult(request))


async def do_not_cache_runs_each_time(client: Client) -> None:
    action = await client.action("date +%N", do_not_cache=True)
    answers = [await client.execute(action) for _ in range(2)]
    equal(len({answer.result.stdout_raw for answer in answers}), 2)
    await refused(Status.NOT_FOUND, client.cache.GetActionResult(re_pb2.GetActionResultRequest(action_digest=action)))


async def the_salt_names_another_result(client: Client) -> None:
    one, two = [await client.run("date +%N", salt=salt) for salt in (b"1", b"2")]
    if one.stdout_raw == two.stdout_raw:
        raise AssertionError("one output for two salts")


async def one_action_runs_once(client: Client) -> None:
    action = await client.action("sleep 1; date +%N")
    results: list[bytes] = []

    async def one() -> None:
        results.append((await client.execute(action)).result.stdout_raw)

    async with anyio.create_task_group() as tg:
        for _ in range(4):
            tg.start_soon(one)
    equal(len(set(results)), 1)


# ── Blobs ───────────────────────────────────────────────────────


async def a_missing_blob_is_named(client: Client) -> None:
    gone = digest_of(uuid.uuid4().bytes)
    action = re_pb2.Action(
        command_digest=await client.put(re_pb2.Command(arguments=[SHELL]).SerializeToString()), input_root_digest=gone
    )
    error = await refused(Status.FAILED_PRECONDITION, client.execute(await client.put(action.SerializeToString())))
    details = [detail for detail in error.details or () if isinstance(detail, error_details_pb2.PreconditionFailure)]
    violation = details[0].violations[0]
    equal((violation.type, violation.subject), ("MISSING", f"blobs/{gone.hash}/{gone.size_bytes}"))
    answer = await client.cas.FindMissingBlobs(re_pb2.FindMissingBlobsRequest(blob_digests=[gone, digest_of(b"")]))
    equal(list(answer.missing_blob_digests), [gone])
    await refused(Status.NOT_FOUND, client.cas.GetTree(re_pb2.GetTreeRequest(root_digest=gone)))


async def byte_streams(client: Client) -> None:
    data = os.urandom(3_000_000)
    digest = digest_of(data)
    name = f"uploads/{uuid.uuid4()}/blobs/{digest.hash}/{digest.size_bytes}"

    async def write(name: str, data: bytes) -> bytestream_pb2.WriteResponse:
        requests = [
            bytestream_pb2.WriteRequest(
                resource_name=name, write_offset=at, data=data[at : at + 65536], finish_write=at + 65536 >= len(data)
            )
            for at in range(0, len(data), 65536)
        ]
        return await client.stream.Write(requests)

    status = await client.stream.QueryWriteStatus(bytestream_pb2.QueryWriteStatusRequest(resource_name=name))
    equal((status.committed_size, status.complete), (0, False))
    await refused(Status.INVALID_ARGUMENT, write(name, data[:-1] + b"?" if data[-1:] != b"?" else data[:-1] + b"!"))
    equal((await write(name, data)).committed_size, len(data))
    status = await client.stream.QueryWriteStatus(bytestream_pb2.QueryWriteStatusRequest(resource_name=name))
    equal((status.committed_size, status.complete), (len(data), True))

    async def read(**fields: int) -> bytes:
        request = bytestream_pb2.ReadRequest(resource_name=f"blobs/{digest.hash}/{digest.size_bytes}", **fields)
        return b"".join(part.data for part in await client.stream.Read(request))

    equal(await read(), data)
    equal(await read(read_offset=1_500_000, read_limit=10), data[1_500_000:1_500_010])


CASES: Final[tuple[Callable[[Client], Awaitable[None]], ...]] = (
    input_files_are_files,
    input_symlinks,
    a_file_names_a_store_path,
    an_entry_has_one_name,
    a_name_stays_in_the_root,
    times_are_constant,
    the_environment_is_the_commands,
    a_bare_program_is_found_in_the_path,
    a_relative_program_is_in_the_working_directory,
    the_working_directory,
    a_failure_has_outputs_and_runs_again,
    a_signal_is_an_exit_code,
    a_timeout_ends_the_command,
    a_platform_that_is_not_this_one_is_refused,
    output_kinds,
    output_directories_as_directories,
    the_old_output_fields,
    an_empty_file_and_an_empty_directory,
    a_large_stdout_is_a_blob,
    a_result_is_kept,
    a_client_cannot_write_the_cache,
    do_not_cache_runs_each_time,
    the_salt_names_another_result,
    one_action_runs_once,
    a_missing_blob_is_named,
    byte_streams,
)


async def main() -> int:
    failed = 0
    channel = Channel(path=os.environ["REAPI_SOCKET"])
    try:
        for case in CASES:
            try:
                with anyio.fail_after(60):
                    await case(Client(channel))
            except Exception as error:
                failed += 1
                print(f"FAILED {case.__name__}: {error!r}")
                traceback.print_exc(limit=-3)
            else:
                print(f"passed {case.__name__}")
            sys.stdout.flush()
    finally:
        channel.close()
    print(f"{len(CASES)} cases, {failed} failed")
    if not failed:
        Path(os.environ["RESULT"]).write_text("passed\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(anyio.run(main))
