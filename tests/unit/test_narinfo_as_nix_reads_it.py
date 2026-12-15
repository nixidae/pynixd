"""A narinfo and a copied path read as Nix 2.35 reads them. nixidae/nixidae#1008, nixidae/nixidae#1709.

Each case was checked against Nix's own `NarInfo` constructor through huggorm (`Store.parse_nar_info`);
`tests/client/test_parse_nar_info.py` compares the two parsers on generated narinfos.
"""

from __future__ import annotations

import pytest

from nix_daemon_protocol.experimental_features import reading_experimental_features
from nix_daemon_protocol.ids import StoreId
from pynixd.config import HTTPBinaryCacheSpec
from pynixd.store.binary_cache import parse_narinfo
from pynixd.store.copied import as_copied
from pynixd.store.http_binary_cache import HTTPBinaryCacheStore
from pynixd_store.nar_info import parse_nar_info

STORE = "/nix/store"
REF = "dddddddddddddddddddddddddddddddd-bar"
NARINFO = """StorePath: /nix/store/00000000000000000000000000000001-hello
URL: nar/abc.nar.bz2
FileSize: 100
NarHash: sha256:1b8m03r63zqhnjf7l5wnldhh7c134ap5vpj0850ymkq1iyzicy5s
NarSize: 200
References: \nDeriver: unknown-deriver
"""


def read(text: str) -> object:
    return parse_nar_info(text, STORE, "t.narinfo")


def test_no_compression_line_means_bzip2() -> None:
    """`nar-info.cc:99`: an absent `Compression:` is bzip2, not none."""
    info = parse_narinfo(NARINFO, expected_path=None)

    assert info is not None
    assert info.compression == "bzip2"


def test_unknown_deriver_names_none() -> None:
    """`nar-info.cc:84`."""
    assert parse_nar_info(NARINFO, STORE, "t").deriver is None


def test_a_narinfo_without_nar_hash_is_corrupt() -> None:
    """`nar-info.cc:102`: no NarHash, or NarSize 0, names no NAR to check."""
    assert (
        parse_narinfo(
            NARINFO.replace("NarHash: sha256:1b8m03r63zqhnjf7l5wnldhh7c134ap5vpj0850ymkq1iyzicy5s\n", ""), None
        )
        is None
    )
    assert parse_narinfo(NARINFO.replace("NarSize: 200", "NarSize: 0"), None) is None


def test_a_corrupt_narinfo_is_no_answer() -> None:
    """NIX-DEVIATION (#27) in `binary_cache.parse_narinfo`: Nix raises, and pynixd answers the path as absent from
    this cache, with a warning."""
    assert parse_narinfo(NARINFO.replace("URL: nar/abc.nar.bz2\n", ""), None) is None


@pytest.mark.parametrize(
    "line",
    [f"References: ../../../etc/passwd {REF}", f"References: {REF}/../x", "Deriver: ../x.drv", "Deriver: "],
)
def test_a_reference_or_deriver_is_a_store_path_name(line: str) -> None:
    """`nar-info.cc:81`, `:85`: `StorePath(r)` refuses what is no base name of a store path."""
    with pytest.raises(ValueError, match="store path"):
        read(NARINFO.replace("References: \nDeriver: unknown-deriver\n", line + "\n"))


@pytest.mark.parametrize(("size", "read_as"), [("+5", 5), ("05", 5), (str(2**64 - 1), 2**64 - 1)])
def test_a_size_reads_as_string2int(size: str, read_as: int) -> None:
    """`string2Int<uint64_t>` (`util.cc:105`) is `boost::lexical_cast`, which takes one leading `+`."""
    assert parse_nar_info(NARINFO.replace("NarSize: 200", f"NarSize: {size}"), STORE, "t").nar_size == read_as


@pytest.mark.parametrize("size", [" 5", "5 ", "+", "-0", "0x5", str(2**64)])
def test_a_size_that_is_no_count_is_corrupt(size: str) -> None:
    with pytest.raises(ValueError, match="invalid NarSize at line 5"):
        read(NARINFO.replace("NarSize: 200", f"NarSize: {size}"))


def test_the_value_starts_two_bytes_after_the_colon() -> None:
    """`nar-info.cc:47`: the byte after `:` is skipped whatever it is, a newline too. So `References:` with no
    space reads the next line as its value, which names no store path."""
    assert parse_nar_info(NARINFO.replace("URL: ", "URL:x"), STORE, "t").url == "nar/abc.nar.bz2"
    with pytest.raises(ValueError, match="is too short to be a valid store path"):
        read(NARINFO.replace("References: \n", "References:\n"))


def test_a_second_references_line_is_corrupt_after_a_first_with_paths() -> None:
    """`nar-info.cc:79`: the check is that the set is empty, so an empty first line does not count."""
    two = NARINFO.replace("References: \n", f"References: \nReferences: {REF}\n")
    assert parse_nar_info(two, STORE, "t").references == {REF}
    with pytest.raises(ValueError, match="extra References at line 7"):
        read(two.replace("References: \n", f"References: {REF}\n"))


def test_a_last_line_needs_its_newline() -> None:
    with pytest.raises(ValueError, match="expecting '\\\\n' at line 7"):
        read(NARINFO.removesuffix("\n"))


def test_a_hash_names_its_algorithm() -> None:
    """`Hash::parseAnyPrefixed` (`hash.cc:229`): a bare digest is a bad hash, an unknown algorithm its own error."""
    with pytest.raises(ValueError, match="bad hash at line 4"):
        read(NARINFO.replace("NarHash: sha256:", "NarHash: "))
    with pytest.raises(ValueError, match="unknown hash algorithm"):
        read(NARINFO.replace("NarHash: sha256:", "NarHash: sha7:"))


@pytest.mark.parametrize("line", ["URL: \udcffnar/x.nar", "Sig: \udcff:" + "A" * 88])
def test_a_url_or_key_name_that_is_no_utf8_is_refused(line: str) -> None:
    """NIX-DEVIATION (#27) in `nar_info.parse_nar_info`: Nix keeps the URL and a key name as bytes, and pynixd
    holds text."""
    with pytest.raises(UnicodeDecodeError):
        read(NARINFO.replace("URL: nar/abc.nar.bz2", line))


def test_another_field_that_is_no_utf8_is_refused_in_nix_words() -> None:
    """A character cut at the value's start is no UTF-8, and Nix's own check names the field."""
    with pytest.raises(ValueError, match="invalid NarSize at line 5"):
        read(NARINFO.replace("NarSize: 200", "NarSize:\u00e9200"))


def test_a_provenance_line_is_kept_as_written() -> None:
    """Determinate's `Provenance:` (`nar-info.cc:94` of Determinate v3.24.0); Nix ignores the line."""
    assert parse_nar_info(NARINFO + 'Provenance: {"a":1}\n', STORE, "t").path_info().info.provenance == '{"a":1}'


def test_a_copy_is_never_ultimate() -> None:
    """`daemon.cc:516` registers every copied path with `ultimate = false`."""
    info = parse_nar_info(NARINFO, STORE, "t").path_info()
    built_here = info.model_copy(update={"info": info.info.model_copy(update={"ultimate": True})})

    assert as_copied(built_here).info.ultimate is False


def test_the_nar_url_stays_under_the_cache() -> None:
    """Nix fetches `<cache>/<url>`; `urljoin` followed a `//host` URL out of the cache."""
    store = HTTPBinaryCacheStore(HTTPBinaryCacheSpec(store_id=StoreId("cache"), url="https://cache.example/sub"))
    info = parse_narinfo(NARINFO.replace("URL: nar/abc.nar.bz2", "URL: //evil.example/x.nar"), None)

    assert info is not None
    assert store.nar_url(info) == "https://cache.example/sub/evil.example/x.nar"


GIT_CA = "CA: fixed:git:sha1:" + "0" * 40 + "\n"


def test_a_git_hashed_address_needs_git_hashing() -> None:
    """#1732: `ContentAddress::parse` requires `git-hashing` for `fixed:git:` (`content-address.cc:154`); a cache's
    narinfo is untrusted, so the line refuses without it, in Nix's words."""
    with (
        reading_experimental_features(()),
        pytest.raises(ValueError, match=r"experimental Nix feature .*git-hashing.* is disabled"),
    ):
        read(NARINFO + GIT_CA)
    with reading_experimental_features(("git-hashing",)):
        info = parse_nar_info(NARINFO + GIT_CA, STORE, "t.narinfo")
    assert info.ca is not None
    assert info.ca.render().startswith("fixed:git:sha1:")
