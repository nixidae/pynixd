"""Who can change a file that pynixd runs: each way to do so is refused. docs/design/rules.md, "The permission check"."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from pynixd import trusted_file
from pynixd.trusted_file import MAX_BYTES, MAX_LINKS, NOBODY, Owners, UntrustedFileError, check_trusted, read_trusted

ME = os.getuid()
OWNERS = Owners(frozenset({ME}), Path("/nix/store"))
RULE = Path("/etc/pynixd/rule.nix")


@pytest.fixture
def root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A tree that nobody else can write, in the place of `/`. The paths of the tests are below it."""
    monkeypatch.setattr(trusted_file, "_ROOT", tmp_path)
    for name in ("etc/pynixd", "nix/store/aaa-rules", "srv"):
        (tmp_path / name).mkdir(parents=True)
    for folder in tmp_path.rglob("*"):
        folder.chmod(0o755)
    tmp_path.chmod(0o755)
    (tmp_path / "nix/store").chmod(0o1775)
    for name in ("etc/pynixd/rule.nix", "nix/store/aaa-rules/rule.nix", "srv/rule.nix"):
        (tmp_path / name).write_text(name)
        (tmp_path / name).chmod(0o644)
    return tmp_path


@pytest.mark.parametrize(
    ("path", "text"),
    [
        ("/etc/pynixd/rule.nix", "etc/pynixd/rule.nix"),
        ("/etc/../srv/./rule.nix", "srv/rule.nix"),
        ("/../etc/pynixd/rule.nix", "etc/pynixd/rule.nix"),
        ("/nix/store/aaa-rules/rule.nix", "nix/store/aaa-rules/rule.nix"),
    ],
)
def test_a_file_that_only_its_owner_can_change(root: Path, path: str, text: str) -> None:
    del root
    assert read_trusted(Path(path), OWNERS) == text.encode()


@pytest.mark.parametrize("target", ["/srv/rule.nix", "../../srv/rule.nix", "/nix/store/aaa-rules/rule.nix"])
def test_a_link_leads_to_its_target(root: Path, target: str) -> None:
    (root / "etc/pynixd/link.nix").symlink_to(target)
    assert read_trusted(Path("/etc/pynixd/link.nix"), OWNERS) == target.replace("../", "").lstrip("/").encode()


def test_a_linked_directory_is_followed_from_where_it_leads(root: Path) -> None:
    (root / "etc/rules").symlink_to("../nix/store/aaa-rules")
    assert read_trusted(Path("/etc/rules/rule.nix"), OWNERS) == b"nix/store/aaa-rules/rule.nix"
    # The parent of the link's target, and not of the link.
    (root / "nix/store/other").write_text("other")
    (root / "nix/store/other").chmod(0o444)
    assert read_trusted(Path("/etc/rules/../other"), OWNERS) == b"other"


@pytest.mark.parametrize(
    ("name", "mode", "says"),
    [
        ("etc/pynixd/rule.nix", 0o664, r"group \d+ can write '/etc/pynixd/rule.nix' \(mode 0664\)"),
        ("etc/pynixd/rule.nix", 0o646, "everybody can write '/etc/pynixd/rule.nix'"),
        ("etc/pynixd", 0o775, r"group \d+ can write '/etc/pynixd'"),
        ("etc", 0o757, "everybody can write '/etc'"),
        # A sticky directory keeps a file, and not the name of one that is missing after a restart.
        ("etc/pynixd", 0o1777, "everybody can write '/etc/pynixd'"),
        ("etc/pynixd", 0o1775, r"group \d+ can write '/etc/pynixd'"),
        (".", 0o777, "everybody can write '/'"),
    ],
)
def test_what_others_can_write_is_refused(root: Path, name: str, mode: int, says: str) -> None:
    (root / name).chmod(mode)
    with pytest.raises(UntrustedFileError, match=says):
        read_trusted(RULE, OWNERS)


@pytest.mark.parametrize(("mode", "refused"), [(0o1775, False), (0o775, True), (0o1777, True)])
def test_the_store_directory_is_the_one_exception_and_only_as_nix_makes_it(
    root: Path, mode: int, refused: bool
) -> None:
    (root / "nix/store").chmod(mode)
    path = Path("/nix/store/aaa-rules/rule.nix")
    if not refused:
        assert read_trusted(path, OWNERS)
        return
    with pytest.raises(UntrustedFileError, match="can write '/nix/store'"):
        read_trusted(path, OWNERS)


def test_a_safe_file_behind_a_link_in_an_open_directory_is_refused(root: Path) -> None:
    (root / "srv/link.nix").symlink_to("/etc/pynixd/rule.nix")
    (root / "srv").chmod(0o777)
    with pytest.raises(UntrustedFileError, match="everybody can write '/srv'"):
        read_trusted(Path("/srv/link.nix"), OWNERS)


def test_a_link_from_a_safe_directory_into_an_open_one_is_refused(root: Path) -> None:
    (root / "etc/pynixd/link.nix").symlink_to("/srv/rule.nix")
    (root / "srv").chmod(0o777)
    with pytest.raises(UntrustedFileError, match="everybody can write '/srv'"):
        read_trusted(Path("/etc/pynixd/link.nix"), OWNERS)


@pytest.mark.parametrize("name", ["/", "/etc", "/etc/pynixd", "/etc/pynixd/rule.nix", "/etc/pynixd/link.nix"])
def test_what_belongs_to_another_user_is_refused(root: Path, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """No test can give a file away without root, so the check hears of another owner for one of them."""
    (root / "etc/pynixd/link.nix").symlink_to("rule.nix")
    check = trusted_file._check
    seen: list[Path] = []

    def other_owner(here: Path, found: os.stat_result, owners: Owners | None) -> None:
        seen.append(here)
        if str(here) == name:
            fields = list(found)
            fields[4] = NOBODY
            found = os.stat_result(fields)
        check(here, found, owners)

    monkeypatch.setattr(trusted_file, "_check", other_owner)
    with pytest.raises(UntrustedFileError, match=f"'{name}' belongs to user {NOBODY} .*user namespace"):
        read_trusted(Path("/etc/pynixd/link.nix"), OWNERS)
    assert seen[-1] == Path(name)


def test_the_file_of_another_user_is_refused(root: Path) -> None:
    del root
    with pytest.raises(UntrustedFileError, match=f"belongs to user {ME}, and not to user {ME + 1}"):
        read_trusted(RULE, Owners(frozenset({ME + 1}), Path("/nix/store")))


@pytest.mark.parametrize(
    ("path", "refused"), [("/nix/store/aaa-rules/rule.nix", False), ("/etc/pynixd/rule.nix", True)]
)
def test_the_owner_of_pynixds_code_counts_in_the_store_alone(
    root: Path, monkeypatch: pytest.MonkeyPatch, path: str, refused: bool
) -> None:
    """A guest with the store of its host: pynixd's own code belongs to `nobody` there, and so does each rule."""
    del root
    check = trusted_file._check

    def nobodys(here: Path, found: os.stat_result, owners: Owners | None) -> None:
        if here.name in {"rule.nix", "aaa-rules", "store"}:
            fields = list(found)
            fields[4] = NOBODY
            found = os.stat_result(fields)
        check(here, found, owners)

    monkeypatch.setattr(trusted_file, "_check", nobodys)
    owners = Owners(frozenset({ME}), Path("/nix/store"), in_store=frozenset({NOBODY}))
    if not refused:
        assert read_trusted(Path(path), owners)
        return
    with pytest.raises(UntrustedFileError, match=f"belongs to user {NOBODY}"):
        read_trusted(Path(path), owners)


def test_a_loop_of_links_ends(root: Path) -> None:
    (root / "etc/a").symlink_to("b")
    (root / "etc/b").symlink_to("a")
    with pytest.raises(UntrustedFileError, match=f"more than {MAX_LINKS} links"):
        read_trusted(Path("/etc/a"), OWNERS)


def test_a_fifo_does_not_hold_the_start(root: Path) -> None:
    os.mkfifo(root / "etc/pynixd/fifo", 0o600)
    with pytest.raises(UntrustedFileError, match="not a regular file"):
        read_trusted(Path("/etc/pynixd/fifo"), OWNERS)


def test_a_directory_is_no_rule(root: Path) -> None:
    del root
    with pytest.raises(UntrustedFileError, match="'/etc/pynixd' is not a regular file"):
        read_trusted(RULE.parent, OWNERS)


@pytest.mark.parametrize(("size", "refused"), [(MAX_BYTES, False), (MAX_BYTES + 1, True)])
def test_a_large_file_is_refused(root: Path, size: int, refused: bool) -> None:
    (root / "etc/pynixd/rule.nix").write_text("x" * size)
    if not refused:
        assert len(read_trusted(RULE, OWNERS)) == size
        return
    with pytest.raises(UntrustedFileError, match="larger than 128 KiB"):
        read_trusted(RULE, OWNERS)


def test_a_relative_path_is_refused() -> None:
    with pytest.raises(UntrustedFileError, match="not an absolute path"):
        read_trusted(Path("rule.nix"), OWNERS)


def test_a_missing_file_says_so(root: Path) -> None:
    del root
    with pytest.raises(FileNotFoundError):
        read_trusted(Path("/etc/pynixd/none"), OWNERS)
    with pytest.raises(NotADirectoryError):
        read_trusted(RULE / "below", OWNERS)


def test_the_text_is_the_one_of_the_checked_file(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Another file takes the name after the walk."""
    opened = trusted_file._open

    def replaced(path: Path, owners: Owners | None) -> tuple[int, Path]:
        found = opened(path, owners)
        (root / "etc/pynixd/other").write_text("other")
        (root / "etc/pynixd/other").rename(root / "etc/pynixd/rule.nix")
        return found

    monkeypatch.setattr(trusted_file, "_open", replaced)
    assert read_trusted(RULE, OWNERS) == b"etc/pynixd/rule.nix"


def test_nobody_is_asked_about_owners_in_a_build(root: Path) -> None:
    (root / "etc").chmod(0o777)
    assert read_trusted(RULE, None) == b"etc/pynixd/rule.nix"
    with pytest.raises(UntrustedFileError, match="not a regular file"):
        read_trusted(Path("/etc"), None)


def test_macos_takes_a_file_of_the_store_only(root: Path) -> None:
    """An ACL of macOS shows in no mode bit."""
    (root / "etc/pynixd/link.nix").symlink_to("/nix/store/aaa-rules/rule.nix")
    owners = Owners(frozenset({ME}), Path("/nix/store"), only_store=True)
    assert read_trusted(Path("/etc/pynixd/link.nix"), owners) == b"nix/store/aaa-rules/rule.nix"
    with pytest.raises(UntrustedFileError, match="on macOS only a file there is safe"):
        read_trusted(RULE, owners)


def test_a_directory_is_checked_as_a_file_is(root: Path) -> None:
    check_trusted(Path("/etc/pynixd"), OWNERS)
    (root / "etc/pynixd").chmod(0o775)
    with pytest.raises(UntrustedFileError, match="can write '/etc/pynixd'"):
        check_trusted(Path("/etc/pynixd"), OWNERS)


def test_no_descriptor_stays_open(root: Path) -> None:
    before = len(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").exists() else 0
    read_trusted(RULE, OWNERS)
    check_trusted(RULE, OWNERS)
    with pytest.raises(UntrustedFileError):
        read_trusted(RULE.parent, OWNERS)
    (root / "etc/pynixd/rule.nix").chmod(0o666)
    for _ in range(3):
        with pytest.raises(UntrustedFileError):
            read_trusted(RULE, OWNERS)
    if before:
        assert len(os.listdir("/proc/self/fd")) == before
