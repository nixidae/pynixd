from __future__ import annotations

from pathlib import Path

import pytest

from pynixd_containerfile import buildah, buildkit
from pynixd_containerfile.__main__ import ENGINES, engine_for
from pynixd_containerfile.engine import (
    CACHE_MAX_VARIABLE,
    CACHE_VARIABLE,
    DEFAULT_MAX_BYTES,
    REGISTRIES,
    SIGNATURE_POLICY,
    EngineError,
    Workspace,
    cache_max_bytes,
    default_max_bytes,
    environment,
)
from pynixd_containerfile.request import Request, RequestError, parse
from tests.conftest import OUT, attrs

LAYOUT = Path("/nix/store/gggg-base-oci")
DIGEST = "sha256:" + "ab" * 32


def _options(args: list[str], flag: str) -> list[str]:
    return [args[i + 1] for i, arg in enumerate(args) if arg == flag]


def test_each_engine_is_found_by_its_name() -> None:
    assert sorted(ENGINES) == ["buildah", "buildkit"]
    assert engine_for(parse(attrs(engine="buildkit"))).name == "buildkit"


def test_an_unknown_engine_names_the_known_ones() -> None:
    with pytest.raises(RequestError, match="no engine is called 'kaniko'; these are: buildah, buildkit"):
        engine_for(parse(attrs(engine="kaniko")))


def test_the_workspace_keeps_the_cache_pynixd_binds(tmp_path: Path) -> None:
    containerfile = tmp_path / "hash-Containerfile"
    containerfile.write_text("FROM scratch\n")
    request = parse(attrs(containerfile=str(containerfile)))
    workspace = Workspace.create(request, tmp_path / "build", {CACHE_VARIABLE: str(tmp_path / "slot")})

    assert workspace.cache == tmp_path / "slot" / "buildah"
    assert workspace.policy.read_text() == SIGNATURE_POLICY
    assert workspace.registries.read_text() == REGISTRIES
    assert workspace.containerfile.read_text() == "FROM scratch\n"
    assert workspace.containerfile.parent != containerfile.parent


def test_without_pynixd_the_cache_goes_with_the_build(tmp_path: Path) -> None:
    containerfile = tmp_path / "Containerfile"
    containerfile.write_text("FROM scratch\n")
    request = parse(attrs(engine="buildkit", containerfile=str(containerfile)))

    workspace = Workspace.create(request, tmp_path / "build", {})

    assert workspace.cache == tmp_path / "build" / "containerfile" / "cache" / "buildkit"


def test_the_engine_gets_a_home_a_temporary_directory_and_a_ca_file(tmp_path: Path) -> None:
    programs = [Path("/nix/store/a/bin/buildkitd"), Path("/nix/store/a/bin/buildctl"), Path("/nix/store/r/bin/runc")]
    env = environment({"PATH": "/p"}, tmp_path / "home", tmp_path / "tmp", Path("/nix/store/ca.crt"), programs)

    assert env["PATH"] == "/nix/store/a/bin:/nix/store/r/bin:/p", "runc is not on PATH, where buildkitd looks"
    assert env["HOME"] == str(tmp_path / "home")
    assert env["TMPDIR"] == str(tmp_path / "tmp")
    assert env["SSL_CERT_FILE"] in {"/nix/store/ca.crt", "/etc/ssl/certs/ca-certificates.crt"}


def test_buildah_builds_with_chroot_isolation_on_the_cache(request_: Request, workspace: Workspace) -> None:
    request = parse(attrs(buildArgs={"B": "2", "A": "1"}, target="final", noCache=True))
    head = buildah.global_args(Path("/bin/buildah"), workspace)
    args = buildah.build_args(request, workspace)

    assert _options(head, "--root") == [str(workspace.cache / "storage")]
    assert _options(head, "--storage-driver") == ["vfs"]
    assert _options(args, "--isolation") == ["chroot"]
    assert _options(args, "--build-arg") == ["A=1", "B=2"]
    assert _options(args, "--target") == ["final"]
    assert _options(args, "--platform") == ["linux/amd64"]
    assert _options(args, "--file") == [str(workspace.containerfile)]
    assert "--no-cache" in args
    assert args[-1] == request.context.as_posix()
    assert "--no-cache" not in buildah.build_args(request_, workspace)


def test_buildah_tags_no_build_and_names_each_store_image_by_its_hash(request_: Request, workspace: Workspace) -> None:
    args = buildah.build_args(request_, workspace)

    assert "--tag" not in args, "rmi of the tag would delete the layer cache under it"
    assert _options(args, "--iidfile") == [str(buildah.image_id_path(workspace))]
    assert buildah.push_args(request_, workspace, "sha256:abc")[-2:] == ["sha256:abc", f"oci:{OUT}"]
    assert buildah.store_image_name(LAYOUT) == "localhost/pynixd-containerfile/base:gggg"


@pytest.mark.parametrize(
    ("name", "stored"),
    [
        ("base", "localhost/base:latest"),
        ("alpine:3", "localhost/alpine:3"),
        ("library/alpine", "localhost/library/alpine:latest"),
        ("docker.io/library/alpine:3", "docker.io/library/alpine:3"),
        ("localhost/x@sha256:" + "a" * 64, "localhost/x@sha256:" + "a" * 64),
        ("registry:5000/x", "registry:5000/x:latest"),
    ],
)
def test_buildah_removes_a_from_name_by_the_name_it_stored(name: str, stored: str) -> None:
    assert buildah.local_name(name) == stored


def test_buildkit_runs_its_daemon_on_the_cache(workspace: Workspace) -> None:
    request = parse(attrs(engine="buildkit"))
    args = buildkit.daemon_args(request, workspace)

    assert _options(args, "--root") == [str(workspace.cache)]
    assert _options(args, "--oci-worker-binary") == ["/nix/store/eeee-runc/bin/runc"]
    assert _options(args, "--oci-worker-snapshotter") == ["native"]


def test_buildkit_changes_nothing_a_host_buildkitd_uses(workspace: Workspace) -> None:
    """No CNI or bridge in the host's network, no containerd worker, and no host configuration."""
    args = buildkit.daemon_args(parse(attrs(engine="buildkit")), workspace)

    assert _options(args, "--oci-worker-net") == ["host"]
    assert _options(args, "--containerd-worker") == ["false"]
    assert _options(args, "--config") == [str(workspace.root / "buildkitd.toml")]


def test_buildkit_prunes_to_the_cap_least_recently_used_first(workspace: Workspace) -> None:
    """The builder prunes, so the daemon's own GC, a minute apart at most, is off."""
    request = parse(attrs(engine="buildkit"))
    args = buildkit.prune_args(request, workspace, 2_500_000)

    assert args[args.index("prune") :] == ["prune", "--all", "--keep-storage", "2.500000"]
    assert _options(args, "--addr") == [f"unix://{workspace.root / 'buildkitd.sock'}"]
    assert "--oci-worker-gc=false" in buildkit.daemon_args(request, workspace)


def test_an_unset_cache_cap_is_buildkitds_own(tmp_path: Path) -> None:
    cap = default_max_bytes(tmp_path)

    assert 0 < cap <= DEFAULT_MAX_BYTES


@pytest.mark.parametrize(("value", "expected"), [(None, None), ("", None), ("4096", 4096)])
def test_the_plugin_sets_the_cache_cap(value: str | None, expected: int | None) -> None:
    assert cache_max_bytes({} if value is None else {CACHE_MAX_VARIABLE: value}) == expected


@pytest.mark.parametrize("value", ["0", "-1", "1e9", "big"])
def test_a_cache_cap_that_is_no_count_of_bytes_fails(value: str) -> None:
    with pytest.raises(EngineError, match="a count of bytes above zero"):
        cache_max_bytes({CACHE_MAX_VARIABLE: value})


def test_buildkit_gives_each_store_image_as_a_named_context(workspace: Workspace) -> None:
    request = parse(
        attrs(engine="buildkit", bases={"alpine:3": str(LAYOUT)}, buildArgs={"A": "1"}, target="t", noCache=True)
    )
    args = buildkit.build_args(request, workspace, {"alpine:3": DIGEST})

    assert _options(args, "--oci-layout") == [f"base0={LAYOUT}"]
    assert _options(args, "--opt") == [
        "filename=Containerfile",
        "platform=linux/amd64",
        "build-arg:A=1",
        "target=t",
        f"context:alpine:3=oci-layout://base0@{DIGEST}",
    ]
    assert _options(args, "--local") == [f"context={request.context}", f"dockerfile={workspace.containerfile.parent}"]
    assert _options(args, "--output") == [f"type=oci,tar=false,dest={OUT}"]
    assert "--no-cache" in args
