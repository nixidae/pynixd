"""A content address, parsed: :class:`ContentAddress` of ``content-address.hh``, with its hash as bytes.

:class:`content_address.ContentAddress` is the wire scalar that carries the text.
"""

from __future__ import annotations

from dataclasses import dataclass

from .content_address import Method
from .hash import nix32_encode, parse_digest


@dataclass(frozen=True)
class ContentAddress:
    method: Method
    algo: str
    digest: bytes

    @classmethod
    def parse(cls, raw: str) -> ContentAddress:
        """``ContentAddress::parse`` at ``content-address.cc:191``."""
        prefix, sep, rest = raw.partition(":")
        if not sep:
            raise ValueError(f"not a content address because it is not in the form '<prefix>:<rest>': {raw}")
        if prefix == "text":
            method = Method.TEXT
        elif prefix == "fixed":
            method = Method.FLAT
            for candidate in (Method.NAR, Method.GIT):
                if rest.startswith(candidate):
                    method, rest = candidate, rest.removeprefix(candidate)
                    break
        else:
            raise ValueError(
                f"content address prefix '{prefix}' is unrecognized. Recogonized prefixes are 'text' or 'fixed'"
            )
        algo, sep, text = rest.partition(":")
        if not sep:
            raise ValueError(f"content address hash must be in form '<algo>:<hash>', but found: {raw}")
        return cls(method, algo, parse_digest(text, algo))

    def render(self) -> str:
        """``ContentAddress::render``: the form ``ValidPaths.ca`` holds, with the hash in Nix32."""
        head = "text:" if self.method is Method.TEXT else f"fixed:{self.method}"
        return f"{head}{self.algo}:{nix32_encode(self.digest)}"


def output_method(method: str) -> tuple[Method, str]:
    """The method and algorithm a content-addressed output of a derivation names: ``r:sha256``, say."""
    found = next((m for m in (Method.TEXT, Method.NAR, Method.GIT) if method.startswith(m)), Method.FLAT)
    return found, method.removeprefix(found)


def fixed_output_address(method: str, hash_text: str) -> ContentAddress:
    """The address a fixed output of a derivation names: ``r:sha256`` and its hash, say."""
    found, algo = output_method(method)
    return ContentAddress(found, algo, parse_digest(hash_text, algo))
