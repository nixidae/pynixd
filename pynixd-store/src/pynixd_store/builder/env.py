"""The builder's environment: ``initEnv`` (``unix/build/derivation-builder.cc:692``) over ``DesugaredEnv``."""

from __future__ import annotations

import contextlib
import hashlib
import json
import math
import platform
import re
import struct
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import msgspec

from nix_daemon_protocol.derivation_env import (
    PIECE,
    STRUCTURED_ATTRS,
    DerivationEnv,
    Turns,
    off_loop,
    text_size,
    whole_characters,
)
from nix_daemon_protocol.store_path import StorePath, canon_path

from ..hintfmt import magenta
from ..signing import nar_hash_for_a_fingerprint
from ..utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping, Sequence

    from nix_daemon_protocol.valid_path_info import ValidPathInfo

SANDBOX_BUILD_DIR = "/build"
"""``sandbox-build-dir``'s default: the build directory as the builder sees it."""

HOME_DIR = "/homeless-shelter"
"""``DerivationBuilderImpl::homeDir``; it must not exist."""

SANDBOX_HOSTS = "127.0.0.1 localhost\n::1 localhost\n"
"""The sandbox's ``/etc/hosts`` (``chroot-derivation-builder.cc``) when the build has no network."""
NETWORK_NSSWITCH = "hosts: files dns\nservices: files\n"
"""The sandbox's ``/etc/nsswitch.conf`` when the build has the network."""


def sandbox_passwd(uid: int, gid: int, build_dir: str = SANDBOX_BUILD_DIR) -> str:
    """``setupBuildChroot``'s ``/etc/passwd`` (``chroot.cc``)."""
    return (
        f"root:x:0:0:Nix build user:{build_dir}:/noshell\n"
        f"nixbld:x:{uid}:{gid}:Nix build user:{build_dir}:/noshell\n"
        "nobody:x:65534:65534:Nobody:/:/noshell\n"
    )


def sandbox_group(gid: int) -> str:
    """``setupBuildChroot``'s ``/etc/group`` (``chroot.cc``)."""
    return f"root:x:0:\nnixbld:!:{gid}:\nnogroup:x:65534:\n"


def _in_dir(path: str, directory: str) -> bool:
    """``isDirOrInDir``."""
    return path == directory or path.startswith(directory.rstrip("/") + "/")


def impure_host_paths(drv_path: str, wanted: Iterable[str], allowed_prefixes: Iterable[str]) -> list[str]:
    """The ``__impureHostDeps`` a sandbox gets (``getPathsInSandbox``, ``unix/build/unix-derivation-builder.cc:417``).

    Each may be absent on the host. Raises :exc:`ValueError` with Nix's message for one that
    ``allowed-impure-host-deps`` does not permit.
    """
    allowed = [canon_path(prefix) for prefix in allowed_prefixes]
    paths = list(wanted)
    for path in paths:
        canon = canon_path(path)
        if not any(_in_dir(canon, prefix) for prefix in allowed):
            raise ValueError(
                f"derivation '{magenta(drv_path)}' requested impure path '{magenta(path)}', "
                "but it was not in allowed-impure-host-deps"
            )
    return paths


def check_build_dir(build_dir: str, store_dir: str) -> None:
    """``getPathsInSandbox``: the build directory must not hide the store. Raises :exc:`ValueError`."""
    if store_dir.startswith(build_dir):
        raise ValueError("`sandbox-build-dir` must not contain the storeDir")


def hash_placeholder(output_name: str) -> str:
    """``hashPlaceholder`` (``derivations.cc``): what ``builtins.placeholder`` returns."""
    return "/" + nix32_encode(hashlib.sha256(f"nix-output:{output_name}".encode()).digest())


def rewrite_strings(text: str, rewrites: Mapping[str, str]) -> str:
    """``rewriteStrings``: each pair in key order, every occurrence."""
    for old in sorted(rewrites):
        text = text.replace(old, rewrites[old])
    return text


@dataclass(frozen=True)
class BuildEnv:
    variables: dict[str, str]
    files: dict[str, bytes] = field(default_factory=dict)
    """Files written into the build directory before the builder starts, by name."""


class _Unreproduced(ValueError):
    pass


_INT_RANGE = range(-(2**63), 2**64)
"""What nlohmann keeps as an integer; a larger one becomes a double."""

_C_INT_RANGE = range(-(2**31), 2**31)
_X86 = platform.machine() in ("x86_64", "AMD64", "i386", "i486", "i586", "i686")
_U64 = 2**64 - 1

# nlohmann's `kCachedPowers` (`detail/conversions/to_chars.hpp`): 10^k as f * 2^e, for k from -300 in steps of 8.
_CACHED_POWERS = (
    (0xAB70FE17C79AC6CA, -1060), (0xFF77B1FCBEBCDC4F, -1034), (0xBE5691EF416BD60C, -1007),
    (0x8DD01FAD907FFC3C, -980), (0xD3515C2831559A83, -954), (0x9D71AC8FADA6C9B5, -927),
    (0xEA9C227723EE8BCB, -901), (0xAECC49914078536D, -874), (0x823C12795DB6CE57, -847),
    (0xC21094364DFB5637, -821), (0x9096EA6F3848984F, -794), (0xD77485CB25823AC7, -768),
    (0xA086CFCD97BF97F4, -741), (0xEF340A98172AACE5, -715), (0xB23867FB2A35B28E, -688),
    (0x84C8D4DFD2C63F3B, -661), (0xC5DD44271AD3CDBA, -635), (0x936B9FCEBB25C996, -608),
    (0xDBAC6C247D62A584, -582), (0xA3AB66580D5FDAF6, -555), (0xF3E2F893DEC3F126, -529),
    (0xB5B5ADA8AAFF80B8, -502), (0x87625F056C7C4A8B, -475), (0xC9BCFF6034C13053, -449),
    (0x964E858C91BA2655, -422), (0xDFF9772470297EBD, -396), (0xA6DFBD9FB8E5B88F, -369),
    (0xF8A95FCF88747D94, -343), (0xB94470938FA89BCF, -316), (0x8A08F0F8BF0F156B, -289),
    (0xCDB02555653131B6, -263), (0x993FE2C6D07B7FAC, -236), (0xE45C10C42A2B3B06, -210),
    (0xAA242499697392D3, -183), (0xFD87B5F28300CA0E, -157), (0xBCE5086492111AEB, -130),
    (0x8CBCCC096F5088CC, -103), (0xD1B71758E219652C, -77), (0x9C40000000000000, -50),
    (0xE8D4A51000000000, -24), (0xAD78EBC5AC620000, 3), (0x813F3978F8940984, 30),
    (0xC097CE7BC90715B3, 56), (0x8F7E32CE7BEA5C70, 83), (0xD5D238A4ABE98068, 109),
    (0x9F4F2726179A2245, 136), (0xED63A231D4C4FB27, 162), (0xB0DE65388CC8ADA8, 189),
    (0x83C7088E1AAB65DB, 216), (0xC45D1DF942711D9A, 242), (0x924D692CA61BE758, 269),
    (0xDA01EE641A708DEA, 295), (0xA26DA3999AEF774A, 322), (0xF209787BB47D6B85, 348),
    (0xB454E4A179DD1877, 375), (0x865B86925B9BC5C2, 402), (0xC83553C5C8965D3D, 428),
    (0x952AB45CFA97A0B3, 455), (0xDE469FBD99A05FE3, 481), (0xA59BC234DB398C25, 508),
    (0xF6C69A72A3989F5C, 534), (0xB7DCBF5354E9BECE, 561), (0x88FCF317F22241E2, 588),
    (0xCC20CE9BD35C78A5, 614), (0x98165AF37B2153DF, 641), (0xE2A0B5DC971F303A, 667),
    (0xA8D9D1535CE3B396, 694), (0xFB9B7CD9A4A7443C, 720), (0xBB764C4CA7A44410, 747),
    (0x8BAB8EEFB6409C1A, 774), (0xD01FEF10A657842C, 800), (0x9B10A4E5E9913129, 827),
    (0xE7109BFBA19C0C9D, 853), (0xAC2820D9623BF429, 880), (0x80444B5E7AA7CF85, 907),
    (0xBF21E44003ACDD2D, 933), (0x8E679C2F5E44FF8F, 960), (0xD433179D9C8CB841, 986),
    (0x9E19DB92B4E31BA9, 1013),
)  # fmt: skip

# `derivationOptionsFromStructuredAttrs` warns about each (`derivation-options.cc:186`).
_WARNED = (
    "allowedReferences",
    "allowedRequisites",
    "disallowedRequisites",
    "disallowedReferences",
    "maxSize",
    "maxClosureSize",
)
_BOOLS = ("__noChroot", "preferLocalBuild", "allowSubstitutes", "__darwinAllowLocalNetworking")
_STRING_SETS = ("__impureHostDeps", "impureEnvVars", "requiredSystemFeatures")
_SH_VAR_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_STORE_PATH_BASE = re.compile(r"[0-9a-df-np-sv-z]{32}-([A-Za-z0-9+\-._?=]{1,211})")
_EXPORT_FILE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.-]*")
_PLACEHOLDER = re.compile(r"/[0-9a-df-np-sv-z]{52}")
"""``DownstreamPlaceholder::render`` (``downstream-placeholder.cc:8``): a SHA-256 in Nix32."""
_TOKEN_SEPARATORS = re.compile(r"[ \t\n\r]+")
"""``tokenizeString``'s default separators; :meth:`str.split` splits on more."""


def is_store_path(word: str, store_dir: str) -> bool:
    """``StoreDirConfig::isStorePath``: in the store directory itself, with a valid base name."""
    parent, _, base = word.rpartition("/")
    match = _STORE_PATH_BASE.fullmatch(base)
    if parent != store_dir or match is None:
        return False
    name = match.group(1)
    return name not in (".", "..") and not name.startswith((".-", "..-"))


def to_store_path(word: str, store_dir: str) -> str | None:
    """``StoreDirConfig::toStorePath``: the store path that holds *word*, a path in the store, or ``None``."""
    prefix = store_dir + "/"
    if not word.startswith(prefix):
        return None
    slash = word.find("/", len(prefix))
    path = word if slash == -1 else word[:slash]
    return path if is_store_path(path, store_dir) else None


def _refuse_number(text: str) -> Any:
    raise _Unreproduced(f"the number {text}")


def _float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise _Unreproduced(f"the number {text}")
    return value


def _single(value: float) -> float:
    """``static_cast<float>``: :func:`struct.pack` raises exactly where the cast gives an infinity."""
    try:
        (single,) = struct.unpack("f", struct.pack("f", value))
    except OverflowError:
        return math.copysign(math.inf, value)
    return float(single)


def _c_int(value: float) -> int:
    """``static_cast<int>`` of a finite double, as this machine's instruction answers.

    NIX-DEFECT (#23): ``handleSimpleType`` (``parsed-derivations.cc:155``) casts a whole double to ``int``, which C++
    leaves undefined outside ``int``. Measured with Nix 2.35.3 on x86_64: ``cvttsd2si`` gives INT_MIN for every one.
    aarch64's ``fcvtzs`` saturates (Arm ARM; not measured). pynixd copies the machine's value, so a path gets the
    same content from pynixd and from Nix there; Lillecarl/nix#418.
    """
    whole = math.trunc(value)
    if whole in _C_INT_RANGE:
        return whole
    if _X86:
        return _C_INT_RANGE.start
    return max(_C_INT_RANGE.start, min(whole, _C_INT_RANGE.stop - 1))


def _integer(text: str) -> int:
    value = int(text)
    if value not in _INT_RANGE:
        raise _Unreproduced(f"the number {text}")
    return value


def _check_text(value: Any) -> None:
    """A lone surrogate parses in Python, and nlohmann refuses it."""
    if isinstance(value, str):
        value.encode("utf-8")
    elif isinstance(value, list):
        for item in value:
            _check_text(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            key.encode("utf-8")
            _check_text(item)


def _loads(raw: str | bytes) -> Any:
    value = json.loads(raw, parse_float=_float, parse_int=_integer, parse_constant=_refuse_number)
    _check_text(value)
    return value


def _loads_large(raw: str) -> Any:
    """:func:`_loads`, which reads each large string of the object in pieces.

    ``pkgs.writeText`` of a rendered manifest is one string of 28 MB, and :func:`json.loads` holds the GIL 0.14 s for it
    (nixidae/nixidae#2319). msgspec finds the values and builds none.
    """
    try:
        values = msgspec.json.decode(raw.encode(), type=dict[str, msgspec.Raw])
    except msgspec.DecodeError:
        return _loads(raw)
    attrs: dict[str, Any] = {}
    turns = Turns()
    for key, value in values.items():
        turns.pause()
        encoded = bytes(value)
        large = encoded.startswith(b'"') and len(encoded) > _PIECE
        attrs[key] = _large_string(encoded) if large else _loads(encoded)
    return attrs


_JSON_CHARACTERS = re.compile(
    rb"""(?:[^"\\]++|\\["\\/bfnrt]|\\u(?![dD][89abAB])[0-9a-fA-F]{4}|\\u[0-9a-fA-F]{4}\\u[0-9a-fA-F]{4})*+"""
)
"""Whole characters of a JSON string: an escaped high surrogate goes with the escape after it."""


def _large_string(encoded: bytes) -> str:
    """The value of a JSON string that msgspec took."""
    text = ""
    start, last = 1, len(encoded) - 1
    turns = Turns()
    while start < last:
        found = _JSON_CHARACTERS.match(encoded, start, min(start + max(_PIECE, 16), last))
        end = found.end() if found is not None else start
        if end == start:
            raise _Unreproduced("a lone surrogate")
        if end < last:
            end = whole_characters(encoded, end)
        text += _loads(b'"%s"' % encoded[start:end])  # in place: see `Turns`
        start = end
        turns.pause()
    return text


def parse_structured_attrs(raw: str) -> dict[str, Any]:
    """``StructuredAttrs::parse``, refusing what pynixd would not dump as nlohmann does."""
    try:
        attrs = _loads(raw) if len(raw) <= _PIECE else _loads_large(raw)
    except UnicodeEncodeError as e:
        raise _Unreproduced("a lone surrogate") from e
    if not isinstance(attrs, dict):
        raise _Unreproduced("a value that is not an object")
    return attrs


_READ_BY_THE_BUILDER = (
    *_WARNED,
    *_BOOLS,
    *_STRING_SETS,
    "__sandboxProfile",
    "exportReferencesGraph",
    "outputChecks",
    "unsafeDiscardReferences",
)


def builder_attrs(env: Mapping[str, str]) -> Mapping[str, Any]:  # Any: JSON values, each checked by its reader
    """The attributes in ``__json`` that decide how a build runs, after :func:`parse_structured_attrs` of all of it.

    A :class:`DerivationEnv` keeps them. The rest is dropped: it is the size of the derivation.
    """
    text = env[STRUCTURED_ATTRS]

    def read() -> dict[str, Any]:
        attrs = parse_structured_attrs(text)
        return {name: attrs[name] for name in _READ_BY_THE_BUILDER if name in attrs}

    return env.once("builder attrs", text, read) if isinstance(env, DerivationEnv) else read()


async def read_builder_attrs(env: Mapping[str, str]) -> None:
    """Have *env* keep its :func:`builder_attrs`, read off the event loop when it is large. A refusal is kept by none:
    :func:`structured_attrs_reason` gives it."""
    if STRUCTURED_ATTRS in env:
        with contextlib.suppress(ValueError):  # `structured_attrs_reason` reads it again, for its words
            await off_loop(text_size(env), lambda: builder_attrs(env))


def structured_attrs_reason(env: Mapping[str, str]) -> str | None:
    """Why pynixd refuses a ``__structuredAttrs`` build, or ``None``."""
    try:
        attrs = builder_attrs(env)
    except ValueError as e:
        return f"__json with {e}"
    if "passAsFile" in env or any(name in attrs for name in _WARNED):
        return "an attribute structured attrs ignore, which Nix warns about"
    if any(name in attrs and not isinstance(attrs[name], bool) for name in _BOOLS):
        return "a structured attribute that must be a Boolean"
    if "__sandboxProfile" in attrs and not isinstance(attrs["__sandboxProfile"], str):
        return "a structured attribute that must be a string"
    for name in _STRING_SETS:
        if name in attrs and not (isinstance(attrs[name], list) and all(isinstance(word, str) for word in attrs[name])):
            return "a structured attribute that must be a list of strings"
    return None


def _flatten(value: Any) -> Iterable[str]:
    """``flatten`` (``derivation-options.cc:106``)."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from _flatten(item)
    else:
        raise _Unreproduced("a value that is not an array or a string")


def export_graph_error(env: Mapping[str, str], store_dir: str) -> str | None:
    """What ``derivationOptionsFromStructuredAttrs`` throws for a plain ``exportReferencesGraph``, or ``None``.

    ``derivation-options.cc:312`` and ``:317`` check each pair in order, and ``toStorePath`` (``store-api.cc:137``)
    refuses a path outside the store. Structured attrs warn and go on, so they throw nothing here.

    The placeholder of an input's output stands for its path until the input is built. Nix looks it up among the
    inputs (``:127``); this takes any text of that form, and a build refuses one that nothing resolves.
    """
    if "__json" in env:
        return None
    raw = env.get("exportReferencesGraph", "")
    words = [word for word in _TOKEN_SEPARATORS.split(raw) if word]
    if len(words) % 2:
        return f"odd number of tokens in 'exportReferencesGraph': '{magenta(raw)}'"
    for name, path in zip(words[::2], words[1::2], strict=True):
        if not _EXPORT_FILE_NAME.fullmatch(name):
            return f"invalid file name '{magenta(name)}' in 'exportReferencesGraph'"
        if _PLACEHOLDER.fullmatch(path):
            continue
        if not path.startswith(f"{store_dir}/") or path == f"{store_dir}/":
            return f"path '{magenta(path)}' is not in the Nix store"
    return None


async def ignored_export_graph(env: Mapping[str, str]) -> bool:
    """Whether Nix warns that it ignores ``exportReferencesGraph``: structured attrs hold it, and it is no object.

    A plan asks this of each build, and ``__json`` can have many megabytes: it is read only when it has the name.
    """
    if "exportReferencesGraph" not in env.get(STRUCTURED_ATTRS, ""):
        return False
    await read_builder_attrs(env)
    return not isinstance(builder_attrs(env).get("exportReferencesGraph", {}), dict)


def export_requests(env: Mapping[str, str], store_dir: str) -> dict[str, list[StorePath]]:
    """``DerivationOptions::exportReferencesGraph``: each name and its store paths, in Nix's ``std::map`` order.

    :exc:`ValueError` names what pynixd refuses: what Nix refuses or
    warns about, and a derived path, which a :class:`BasicDerivation` cannot resolve.
    """
    requests: dict[str, set[str]] = {}
    if "__json" in env:
        graph = builder_attrs(env).get("exportReferencesGraph")
        # `derivation-options.cc:298` ignores a value that is no object, with a warning (`ignored_export_graph`).
        if not isinstance(graph, dict):
            return {}
        for key, value in graph.items():
            requests[key] = set(_flatten(value))
    else:
        words = [word for word in _TOKEN_SEPARATORS.split(env.get("exportReferencesGraph", "")) if word]
        if len(words) % 2:
            raise _Unreproduced("an odd number of words")
        for name, path in zip(words[::2], words[1::2], strict=True):
            if not _EXPORT_FILE_NAME.fullmatch(name):
                raise _Unreproduced(f"the file name {name!r}")
            requests[name] = {path}
    # Nix takes the store path that holds each path (`toStorePath` at `derivation-options.cc:174`): NixOS's
    # closure-info names `.../coreutils-9.11/bin/cat`.
    resolved: dict[str, set[str]] = {}
    for name, paths in requests.items():
        if bad := sorted(path for path in paths if to_store_path(path, store_dir) is None):
            raise _Unreproduced(f"the path {bad[0]!r}")
        resolved[name] = {held for path in paths if (held := to_store_path(path, store_dir)) is not None}
    return {name: sorted(StorePath(path) for path in paths) for name, paths in sorted(resolved.items())}


def validity_registration(infos: Sequence[ValidPathInfo]) -> str:
    """``Store::makeValidityRegistration`` without derivers or hashes (``store-api.cc:804``)."""
    lines: list[str] = []
    for info in infos:
        references = sorted(ref.path for ref in info.info.references)
        lines += [info.path.path, "", str(len(references)), *references]
    return "".join(f"{line}\n" for line in lines)


def path_info_json(infos: Sequence[ValidPathInfo]) -> list[dict[str, Any]]:
    """``pathInfoToJSON`` (``parsed-derivations.cc``); *infos* is a closure, so each ``closureSize`` sums within it."""
    by_path = {info.path.path: info for info in infos}
    entries: list[dict[str, Any]] = []
    for info in infos:
        closure = {info.path.path}
        pending = [info.path.path]
        while pending:
            for ref in by_path[pending.pop()].info.references:
                if ref.path not in closure:
                    closure.add(ref.path)
                    pending.append(ref.path)
        entry: dict[str, Any] = {
            "narHash": nar_hash_for_a_fingerprint(info.info.nar_hash),
            "narSize": info.info.nar_size,
            "references": sorted(ref.path for ref in info.info.references),
            "path": info.path.path,
            "valid": True,
            "closureSize": sum(by_path[path].info.nar_size for path in closure),
        }
        if info.info.ca:
            entry["ca"] = str(info.info.ca)
        entries.append(entry)
    return entries


def _multiply(x: tuple[int, int], y: tuple[int, int]) -> tuple[int, int]:
    """``diyfp::mul``: the upper 64 bits of the product, rounded half up after the lowest 32 bits are dropped."""
    return (((x[0] * y[0]) >> 32) + (1 << 31)) >> 32, x[1] + y[1] + 64


def _normalize(f: int, e: int) -> tuple[int, int]:
    shift = 64 - f.bit_length()
    return f << shift, e - shift


def _grisu2_round(digits: list[int], dist: int, delta: int, rest: int, ten_k: int) -> None:
    """``grisu2_round``, in its unsigned 64-bit arithmetic."""
    while (
        rest < dist
        and (delta - rest) & _U64 >= ten_k
        and ((rest + ten_k) & _U64 < dist or (dist - rest) & _U64 > (rest + ten_k - dist) & _U64)
    ):
        digits[-1] -= 1
        rest = (rest + ten_k) & _U64


def _grisu2(value: float) -> tuple[list[int], int]:
    """nlohmann's ``dtoa_impl::grisu2`` for a positive finite double: its digits and decimal exponent.

    Not always the shortest form Python's :func:`repr` gives: measured, 259 of 200,012 random doubles differ.
    """
    bits = struct.unpack("<Q", struct.pack("<d", value))[0]
    big_e, big_f = bits >> 52, bits & ((1 << 52) - 1)
    vf, ve = (big_f, -1074) if big_e == 0 else (big_f + (1 << 52), big_e - 1075)
    m_plus = _normalize(2 * vf + 1, ve - 1)
    minus_f, minus_e = (4 * vf - 1, ve - 2) if big_f == 0 and big_e > 1 else (2 * vf - 1, ve - 1)
    m_minus = (minus_f << (minus_e - m_plus[1]), m_plus[1])
    v = _normalize(vf, ve)

    f = -60 - m_plus[1] - 1
    k = (f * 78913) // (1 << 18) + (f > 0) if f >= 0 else -((-f * 78913) // (1 << 18))
    cached_f, cached_e = _CACHED_POWERS[(300 + k + 7) // 8]
    cached_k = -300 + 8 * ((300 + k + 7) // 8)
    w = _multiply(v, (cached_f, cached_e))
    w_minus = _multiply(m_minus, (cached_f, cached_e))
    w_plus = _multiply(m_plus, (cached_f, cached_e))
    big_minus, big_plus = w_minus[0] + 1, w_plus[0] - 1
    e = w_plus[1]
    decimal_exponent = -cached_k

    delta, dist = big_plus - big_minus, big_plus - w[0]
    one = 1 << -e
    p1, p2 = big_plus >> -e, big_plus & (one - 1)
    n = len(str(p1))
    pow10 = 10 ** (n - 1)
    digits: list[int] = []
    while n > 0:
        digits.append(p1 // pow10)
        p1 %= pow10
        n -= 1
        rest = (p1 << -e) + p2
        if rest <= delta:
            _grisu2_round(digits, dist, delta, rest, (pow10 << -e) & _U64)
            return digits, decimal_exponent + n
        pow10 //= 10
    m = 0
    while True:
        p2 = (p2 * 10) & _U64
        digits.append(p2 >> -e)
        p2 &= one - 1
        m += 1
        delta, dist = (delta * 10) & _U64, (dist * 10) & _U64
        if p2 <= delta:
            break
    _grisu2_round(digits, dist, delta, p2, one)
    return digits, decimal_exponent - m


def dump_float(value: float) -> str:
    """nlohmann's ``to_chars``: Grisu2 digits, fixed notation for an exponent from -4 to 15, else ``1e+15``."""
    if math.copysign(1.0, value) < 0:
        return "-" + dump_float(-value)
    if value == 0:
        return "0.0"
    raw, decimal_exponent = _grisu2(value)
    digits = "".join(map(str, raw))
    k, n = len(digits), len(digits) + decimal_exponent
    if k <= n <= 15:
        return digits + "0" * (n - k) + ".0"
    if 0 < n <= 15:
        return f"{digits[:n]}.{digits[n:]}"
    if -4 < n <= 0:
        return "0." + "0" * -n + digits
    mantissa = digits if k == 1 else f"{digits[0]}.{digits[1:]}"
    return f"{mantissa}e{'-' if n - 1 < 0 else '+'}{abs(n - 1):02d}"


_PIECE = PIECE
"""The most characters one C call here handles: :func:`build_env` of a large derivation runs on a worker thread."""


def _cut(text: str) -> Iterator[str]:
    """*text*, one :data:`_PIECE` at a time, with a pause for the event loop."""
    turns = Turns()
    for start in range(0, len(text), _PIECE):
        turns.pause()
        yield text[start : start + _PIECE]


def _json_pieces(value: Any) -> Iterator[str]:  # Any: a JSON value
    if isinstance(value, float):
        yield dump_float(value)
    elif isinstance(value, dict):
        yield "{"
        for at, key in enumerate(sorted(value)):
            if at:
                yield ","
            yield from _json_pieces(key)
            yield ":"
            yield from _json_pieces(value[key])
        yield "}"
    elif isinstance(value, list):
        yield "["
        for at, item in enumerate(value):
            if at:
                yield ","
            yield from _json_pieces(item)
        yield "]"
    elif isinstance(value, str) and len(value) > _PIECE:
        yield '"'
        # JSON escapes each character alone, so a cut changes nothing.
        for piece in _cut(value):
            yield json.dumps(piece, ensure_ascii=False)[1:-1]
        yield '"'
    else:
        yield json.dumps(value, ensure_ascii=False)


def dump_json(value: Any) -> str:
    """nlohmann's ``dump()``: keys sorted (``std::map``), no spaces, UTF-8 left unescaped."""
    return "".join(_json_pieces(value))


def _escape_quotes(text: str) -> str:
    return text.replace("'", "'\\''")


def _shell_quote(text: str) -> str:
    """``escapeShellArgAlways`` (``util.cc:216``)."""
    return f"'{_escape_quotes(text)}'"


def _shell_simple(value: Any) -> str | None:
    if isinstance(value, str):
        return _shell_quote(value)
    if isinstance(value, bool):
        return "1" if value else ""
    if isinstance(value, int):
        # `get<int>()` of a 64-bit value: the low 32 bits, signed.
        return str((value + 2**31) % 2**32 - 2**31)
    if isinstance(value, float):
        # `get<float>()` is single precision; a whole one declares `get<int>()` of the double.
        single = _single(value)
        return str(_c_int(value)) if math.isinf(single) or math.ceil(single) == single else None
    if value is None:
        return "''"
    return None


def _shell_pieces(attrs: Mapping[str, Any]) -> Iterator[str]:  # Any: JSON values
    for key in sorted(attrs):
        if not _SH_VAR_NAME.fullmatch(key):
            continue
        value = attrs[key]
        if isinstance(value, str) and len(value) > _PIECE:
            yield f"declare {key}='"
            yield from map(_escape_quotes, _cut(value))
            yield "'\n"
        elif (simple := _shell_simple(value)) is not None:
            yield f"declare {key}={simple}\n"
        elif isinstance(value, list):
            items = [_shell_simple(item) for item in value]
            if all(item is not None for item in items):
                yield f"declare -a {key}=({''.join(f'{item} ' for item in items)})\n"
        elif isinstance(value, dict):
            pairs = {k: _shell_simple(v) for k, v in sorted(value.items())}
            if all(item is not None for item in pairs.values()):
                yield f"declare -A {key}=({''.join(f'[{_shell_quote(k)}]={v} ' for k, v in pairs.items())})\n"


def write_shell(attrs: Mapping[str, Any]) -> str:
    """``StructuredAttrs::writeShell`` (``parsed-derivations.cc``): each value Bash can declare."""
    return "".join(_shell_pieces(attrs))


def _contents(pieces: Iterable[str], rewrites: Mapping[str, str]) -> bytes:
    """The file that *pieces* make, after :func:`rewrite_strings` over the whole of it.

    Joined once and in UTF-8: one character outside the 16-bit range makes a :class:`str` of 28 MB take 110 MB, and
    each copy of it holds the GIL.
    """
    contents = b"".join([piece.encode() for piece in pieces])
    for old in sorted(rewrites):
        contents = contents.replace(old.encode(), rewrites[old].encode())
    return contents


def build_env(
    env: Mapping[str, str],
    *,
    outputs: Iterable[str],
    store_dir: str,
    build_cores: int,
    rewrites: Mapping[str, str],
    fixed_output: bool,
    sandboxed: bool,
    impure_source: Mapping[str, str],
    exported: Mapping[str, Sequence[ValidPathInfo]],
    build_dir: str = SANDBOX_BUILD_DIR,
) -> BuildEnv:
    """The environment the builder runs with. A structured build must pass :func:`structured_attrs_reason` first.

    *fixed_output* and *sandboxed* are ``isFixed`` and ``isSandboxed`` of the derivation's type: an impure
    derivation is neither. *exported* is ``exportReferences`` of each :func:`export_requests` name. *build_dir* is
    ``tmpDirInSandbox``: the host's build directory for a build without the chroot.
    """
    variables = {
        "PATH": "/path-not-set",
        "HOME": HOME_DIR,
        "NIX_STORE": store_dir,
        "NIX_BUILD_CORES": str(build_cores),
    }
    files: dict[str, bytes] = {}
    impure: list[str]
    if "__json" in env:
        # `DesugaredEnv::create`: the JSON and its shell form, and nothing of `drv.env`.
        attrs = parse_structured_attrs(env["__json"])
        attrs["outputs"] = {name: hash_placeholder(name) for name in outputs}
        for key, infos in exported.items():
            attrs[key] = path_info_json(infos)
        files[".attrs.sh"] = _contents(_shell_pieces(attrs), rewrites)
        files[".attrs.json"] = _contents(_json_pieces(attrs), rewrites)
        variables["NIX_ATTRS_SH_FILE"] = f"{build_dir}/.attrs.sh"
        variables["NIX_ATTRS_JSON_FILE"] = f"{build_dir}/.attrs.json"
        impure = list(attrs.get("impureEnvVars", ()))
    else:
        pass_as_file = set(env.get("passAsFile", "").split())
        for name, value in env.items():
            if name in pass_as_file:
                file_name = ".attr-" + nix32_encode(hashlib.sha256(name.encode()).digest())
                files[file_name] = _contents(_cut(value), rewrites)
                variables[name + "Path"] = f"{build_dir}/{file_name}"
            else:
                variables[name] = value
        for file_name, infos in exported.items():
            files[file_name] = _contents(_cut(validity_registration(infos)), rewrites)
        impure = env.get("impureEnvVars", "").split()

    variables["NIX_BUILD_TOP"] = build_dir
    for name in ("TMPDIR", "TEMPDIR", "TMP", "TEMP", "PWD"):
        variables[name] = build_dir
    if fixed_output:
        variables["NIX_OUTPUT_CHECKED"] = "1"
    if not sandboxed:
        for name in impure:
            variables[name] = impure_source.get(name, "")
    variables["NIX_LOG_FD"] = "2"
    variables["TERM"] = "xterm-256color"
    # `rewriteStrings` over `name=value`: a placeholder holds no `=`, so each half rewrites alone.
    return BuildEnv({rewrite_strings(k, rewrites): rewrite_strings(v, rewrites) for k, v in variables.items()}, files)
