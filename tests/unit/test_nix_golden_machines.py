"""The `builders` setting against `src/libstore-tests/machines.cc` (nixidae/nixidae#1693).

`Machine::parseConfig` is `parse_config`. Nix keeps the systems and features of a machine in `std::set`, so
`ElementsAre` checks a sorted order; pynixd keeps a `frozenset`, and the port compares sets.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pynixd.machines import Machine, MachinesError, parse_config
from pynixd.store_url import StoreReference
from tests._conftest.nix_golden import unaccounted, unit_test_data

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

SOURCE = "libstore-tests/machines.cc"

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {"machines/valid": None, "machines/bad_format": None}

HAND_PORTED: set[str] = set()

SCRATCHY = "nix@scratchy.labs.cs.uu.nl"
ITCHY = "nix@itchy.labs.cs.uu.nl"
SCABBY = "nix@scabby.labs.cs.uu.nl"


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(f"machines.{key}" for key in keys)
        return test

    return mark


def authorities(machines: list[Machine]) -> list[str]:
    """`AuthorityMatches` (`machines.cc:66`) of each machine."""
    return sorted(StoreReference.parse(m.store_uri).authority for m in machines)


def assert_defaults(machine: Machine) -> None:
    assert machine.systems == {"TEST_ARCH-TEST_OS"}
    assert machine.ssh_key is None
    assert machine.max_jobs == 1
    assert machine.speed_factor == 1
    assert machine.supported_features == frozenset()
    assert machine.mandatory_features == frozenset()
    assert machine.ssh_public_host_key == ""


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


@ports("getMachinesWithEmptyBuilders")
def test_no_builders_name_no_machine() -> None:
    assert parse_config([], "") == []


@ports("getMachinesUriOnly")
def test_a_host_alone_is_an_ssh_store_with_the_defaults() -> None:
    [machine] = parse_config(["TEST_ARCH-TEST_OS"], SCRATCHY)
    assert StoreReference.parse(machine.store_uri) == StoreReference.parse(f"ssh://{SCRATCHY}")
    assert_defaults(machine)


@ports("getMachinesUriWithPort")
def test_a_host_keeps_its_port() -> None:
    [machine] = parse_config(["TEST_ARCH-TEST_OS"], f"{SCRATCHY}:2222")
    assert StoreReference.parse(machine.store_uri) == StoreReference.parse(f"ssh://{SCRATCHY}:2222")


@ports("getMachinesDefaults")
def test_a_dash_takes_the_default() -> None:
    [machine] = parse_config(["TEST_ARCH-TEST_OS"], f"{SCRATCHY} - - - - - - -")
    assert StoreReference.parse(machine.store_uri) == StoreReference.parse(f"ssh://{SCRATCHY}")
    assert_defaults(machine)


@ports(
    "getMachinesWithNewLineSeparator",
    "getMachinesWithSemicolonSeparator",
    "getMachinesWithCommentsAndSemicolonSeparator",
    "getMachinesWithFunnyWhitespace",
)
@pytest.mark.parametrize(
    ("builders", "expected"),
    [
        (f"{SCRATCHY}\n{ITCHY}", [SCRATCHY, ITCHY]),
        (f"{SCRATCHY} ; {ITCHY}", [SCRATCHY, ITCHY]),
        (
            "# This is a comment ; this is still that comment\n"
            f"{SCRATCHY} ; {ITCHY}\n"
            "# This is also a comment ; this also is still that comment\n"
            f"{SCABBY}\n",
            [SCRATCHY, ITCHY, SCABBY],
        ),
        (
            f"        # comment ; comment\n   {SCRATCHY} ; {ITCHY}   \n\n    \n\n ;;; \n\n ; ; \n{SCABBY}\n\n",
            [SCRATCHY, ITCHY, SCABBY],
        ),
    ],
    ids=["newline", "semicolon", "comments", "whitespace"],
)
def test_machines_split_where_nix_splits_them(builders: str, expected: list[str]) -> None:
    assert authorities(parse_config([], builders)) == sorted(expected)


@ports(
    "getMachinesWithCorrectCompleteSingleBuilder", "getMachinesWithCorrectCompleteSingleBuilderWithTabColumnDelimiter"
)
@pytest.mark.parametrize("gap", ["     ", "\t"], ids=["spaces", "tabs"])
def test_every_column_is_read(gap: str) -> None:
    columns = [SCRATCHY, "i686-linux", "/home/nix/.ssh/id_scratchy_auto", "8", "3", "kvm", "benchmark"]
    [machine] = parse_config([], gap.join([*columns, "SSH+HOST+PUBLIC+KEY+BASE64+ENCODED=="]))
    assert authorities([machine]) == [SCRATCHY]
    assert machine.systems == {"i686-linux"}
    assert machine.ssh_key == "/home/nix/.ssh/id_scratchy_auto"
    assert machine.max_jobs == 8
    assert machine.speed_factor == 3
    assert machine.supported_features == {"kvm"}
    assert machine.mandatory_features == {"benchmark"}
    assert machine.ssh_public_host_key == "SSH+HOST+PUBLIC+KEY+BASE64+ENCODED=="


@ports("getMachinesWithMultiOptions")
def test_a_column_takes_a_comma_list() -> None:
    [machine] = parse_config(
        [],
        f"{SCRATCHY} Arch1,Arch2 - - - SupportedFeature1,SupportedFeature2 MandatoryFeature1,MandatoryFeature2",
    )
    assert authorities([machine]) == [SCRATCHY]
    assert machine.systems == {"Arch1", "Arch2"}
    assert machine.supported_features == {"SupportedFeature1", "SupportedFeature2"}
    assert machine.mandatory_features == {"MandatoryFeature1", "MandatoryFeature2"}


@ports("getMachinesWithIncorrectFormat")
@pytest.mark.parametrize("columns", ["- - eight", "- - -1", "- - 8 three", "- - 8 -3", "- - 8 3 - - BAD_BASE64"])
def test_a_bad_column_is_refused(columns: str) -> None:
    with pytest.raises(MachinesError):
        parse_config([], f"{SCRATCHY} {columns}")


@ports("getMachinesWithCorrectFileReference")
def test_a_file_reference_is_read() -> None:
    path = unit_test_data(SOURCE) / "machines" / "valid"
    assert authorities(parse_config([], f"@{path}")) == sorted([SCRATCHY, ITCHY, "nix@poochie.labs.cs.uu.nl"])


@ports("getMachinesWithCorrectFileReferenceToEmptyFile")
def test_an_empty_file_names_no_machine(tmp_path: Path) -> None:
    path = tmp_path / "empty-machines"
    path.write_text("")
    assert parse_config([], f"@{path}") == []


@ports("getMachinesWithIncorrectFileReference")
def test_a_missing_file_names_no_machine() -> None:
    assert parse_config([], "@/not/a/file") == []


@ports("getMachinesWithCorrectFileReferenceToIncorrectFile")
def test_a_bad_file_is_refused() -> None:
    with pytest.raises(MachinesError):
        parse_config([], f"@{unit_test_data(SOURCE) / 'machines' / 'bad_format'}")
