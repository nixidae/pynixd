from __future__ import annotations

import json
from pathlib import Path

import pytest

from pynixd_containerfile.request import RequestError, parse, read
from tests.conftest import OUT, attrs


def test_the_attributes_become_a_request() -> None:
    request = parse(
        attrs(
            target="final",
            buildArgs={"VERSION": "1"},
            bases={"base": "/nix/store/gggg-base-oci"},
            noCache=True,
            system="aarch64-linux",
        )
    )

    assert request.out == Path(OUT)
    assert request.platform == "linux/arm64"
    assert request.target == "final"
    assert request.build_args == {"VERSION": "1"}
    assert request.bases == {"base": Path("/nix/store/gggg-base-oci")}
    assert request.no_cache is True
    assert request.executables["buildah"] == Path("/nix/store/cccc-buildah/bin/buildah")


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"outputs": {"out": OUT, "doc": OUT}}, "has the one output 'out'"),
        ({"system": "x86_64-darwin"}, "no OCI platform is known for the system 'x86_64-darwin'"),
        ({"engine": ""}, "'engine' must be a non-empty string"),
        ({"target": 3}, "'target' must be a string or null"),
        ({"noCache": "yes"}, "'noCache' must be a boolean"),
        ({"buildArgs": {"A": 1}}, "'buildArgs' must map strings to strings"),
    ],
)
def test_attributes_that_describe_no_build_are_refused(changes: dict[str, object], message: str) -> None:
    with pytest.raises(RequestError, match=message):
        parse(attrs(**changes))


def test_an_empty_target_is_the_last_stage() -> None:
    assert parse(attrs(target="")).target is None


def test_the_request_is_read_from_the_attributes_file(tmp_path: Path) -> None:
    (tmp_path / ".attrs.json").write_text(json.dumps(attrs()))

    assert read(tmp_path / ".attrs.json") == parse(attrs())
