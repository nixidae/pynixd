"""The terms of a build: what it must get from its builder and its derivation does not say (``docs/design/build-terms.md``)."""

from __future__ import annotations

import functools
from typing import Final

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from pynixd_store.builder.capabilities import MEMORY_LIMIT_FEATURE
from pynixd_store.builder.cgroup import size_words

LEAST_MEMORY: Final[int] = 64 * 2**20
"""The smallest memory limit, in bytes: below it, the shell of a build may not start."""


class TermsError(ValueError):
    """Terms that this pynixd cannot read; the text is for the client."""


class Terms(BaseModel):
    """What one build asks of its builder beside the derivation. A builder gives all of it, or does not build.

    Each term needs a feature of the builder (:attr:`features`), so placement treats it as one that the derivation requires.
    """

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    memory: int | None = Field(default=None, ge=LEAST_MEMORY)
    """The most memory, in bytes, that all processes of the build have together."""

    @property
    def features(self) -> frozenset[str]:
        return frozenset() if self.memory is None else frozenset({MEMORY_LIMIT_FEATURE})

    def words(self) -> str:
        return "no memory limit" if self.memory is None else f"a memory limit of {size_words(self.memory)}"

    def to_text(self) -> str:
        """The JSON text that :func:`read_terms` reads. The same terms give the same text."""
        return self.model_dump_json(exclude_none=True)


NO_TERMS: Final = Terms()

TERM_FEATURES: Final = frozenset({MEMORY_LIMIT_FEATURE})
"""The features that only a term asks for. A store offers one only when it says so."""


@functools.lru_cache(maxsize=1024)
def read_terms(text: str) -> Terms:
    """The terms in *text*; raises :exc:`TermsError`, which names each wrong key and holds no value.

    Cached: placement asks for the features of each build many times.
    """
    try:
        return Terms.model_validate_json(text)
    except ValidationError as error:
        wrong = "; ".join(
            f"{'.'.join(str(part) for part in one['loc']) or 'the terms'}: {one['msg']}"
            for one in error.errors(include_input=False, include_url=False, include_context=False)
        )
        raise TermsError(f"cannot read the terms of the build: {wrong}") from None
