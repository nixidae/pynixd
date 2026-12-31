"""The terms of a build: what it must get from its builder and its derivation does not say (``docs/design/build-terms.md``)."""

from __future__ import annotations

import functools
from typing import Annotated, Final

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, ValidationError

from pynixd_store.builder.capabilities import (
    MEMORY_LIMIT_FEATURE,
    RULE_PLUGINS_FEATURE as RULE_PLUGINS_FEATURE,
    TERM_FEATURES as TERM_FEATURES,
    TREE_NAMES_FEATURE as TREE_NAMES_FEATURE,
)
from pynixd_store.builder.cgroup import size_words
from pynixd_store.builder.plugin import SavedTree

LEAST_MEMORY: Final[int] = 64 * 2**20
"""The smallest memory limit, in bytes: below it, the shell of a build may not start."""


class TermsError(ValueError):
    """Terms that this pynixd cannot read; the text is for the client."""


def _in_order(names: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(sorted(set(names)))


class Terms(BaseModel):
    """What one build asks of its builder beside the derivation. A builder gives all of it, or does not build.

    Each term needs a feature of the builder (:attr:`features`), so placement treats it as one that the derivation requires.
    """

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    memory: int | None = Field(default=None, ge=LEAST_MEMORY)
    """The most memory, in bytes, that all processes of the build have together."""
    plugins: Annotated[tuple[str, ...], AfterValidator(_in_order)] = ()
    """The derivation plugins that the build gets, by the feature each one serves, although its derivation does not require it."""
    unsigned: bool = False
    """Nobody answers for an output that :attr:`plugins` can have changed
    (:attr:`~pynixd.config.RulesSettings.sign_plugin_outputs`)."""
    tree: SavedTree | None = None
    """Which saved tree of ``impure-cache`` the build uses. ``None`` is the shared one: only a builder with a bucket knows another."""

    @property
    def features(self) -> frozenset[str]:
        memory = () if self.memory is None else (MEMORY_LIMIT_FEATURE,)
        plugins = (*self.plugins, RULE_PLUGINS_FEATURE) if self.plugins else ()
        tree = () if self.tree is None else (TREE_NAMES_FEATURE,)
        return frozenset((*memory, *plugins, *tree))

    def words(self) -> str:
        memory = [] if self.memory is None else [f"a memory limit of {size_words(self.memory)}"]
        plugins = [f"the plugin '{name}'" for name in self.plugins]
        tree = [] if self.tree is None else [self.tree.words()]
        return " and ".join([*memory, *plugins, *tree]) or "no memory limit and no plugin"

    def to_text(self) -> str:
        """The JSON text that :func:`read_terms` reads. The same terms give the same text.

        Only the terms that are set: a builder refuses a key that it does not know, also with nothing in it.
        """
        return self.model_dump_json(exclude_defaults=True)


NO_TERMS: Final = Terms()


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
