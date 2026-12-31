"""The derivation plugins that a rule adds to a build: ``docs/design/build-terms.md``, "Plugins from a rule"."""

from __future__ import annotations

from itertools import filterfalse
from typing import TYPE_CHECKING, Final

from pynixd_store.builder.impure_cache import KEY_ATTRIBUTE
from pynixd_store.builder.plugin import CONTAINERFILE_FEATURE, IMPURE_CACHE_FEATURE, SHARED_TREE, is_extra

from .routes import RouteError
from .system_features import SystemFeature

if TYPE_CHECKING:
    from collections.abc import Collection

    from pynixd_store.builder.plugin import SavedTree

    from .routes import DrvFacts

_BUILT_IN: Final = frozenset({CONTAINERFILE_FEATURE, IMPURE_CACHE_FEATURE})


def check_tree(tree: SavedTree, features: Collection[str], *, offered: bool | None) -> None:
    """Raises :exc:`RouteError` for a build with *features*, of its derivation and of a rule, that cannot use *tree*.

    *offered*: whether this host, a builder or a pool keeps trees with names, or ``None`` when nobody can tell now.
    """
    if IMPURE_CACHE_FEATURE not in features:
        raise RouteError(
            f"'sandbox.tree' needs a build with the plugin '{IMPURE_CACHE_FEATURE}', which a rule gives it with 'sandbox.plugins'"
        )
    if tree != SHARED_TREE and offered is False:
        raise RouteError(
            f"no builder and no pool can give the build {tree.words()}: only a plugin '{IMPURE_CACHE_FEATURE}' with a 'bucket' keeps trees with names"
        )


def added_plugins(
    names: Collection[str],
    drv: DrvFacts,
    *,
    offered: Collection[str] | None,
    unsigned: bool,
    signs_each_path: bool,
) -> tuple[str, ...]:
    """The plugins among *names* that the build of *drv* gets and does not require itself. Pure.

    *offered*: the plugins that this host, a builder or a pool has, or ``None`` when nobody can tell now.
    *unsigned*: pynixd does not answer for the outputs. *signs_each_path*: the store of this host is a bucket. Raises :exc:`RouteError` for what no builder can do: here the
    client reads it before the inputs, and no machine starts.
    """
    added = tuple(sorted(set(names) - set(drv.features)))
    if offered is not None and (unknown := sorted(set(added) - set(offered))):
        raise RouteError(
            f"no builder and no pool has the plugin '{unknown[0]}' in its 'derivation_plugins'. "
            f"A rule can name: {', '.join(sorted(offered)) or 'none'}"
        )
    if not added:
        return ()
    if len(both := sorted({*filterfalse(is_extra, added), *_BUILT_IN.intersection(drv.features)})) > 1:
        raise RouteError(
            f"a build has one plugin at most beside those of the kind 'extra', and this one gets {' and '.join(map(repr, both))}"
        )
    if unsigned and signs_each_path:
        raise RouteError(
            "'sandbox.plugins' does not go with a store in a bucket and 'rules.sign_plugin_outputs = false': the bucket signs each path"
        )
    if drv.builder.startswith("builtin:"):
        raise RouteError(
            f"'sandbox.plugins' needs a build that runs a program, and '{drv.builder}' is a part of pynixd"
        )
    if unsigned and None in drv.outputs.values():
        raise RouteError(
            "'sandbox.plugins' needs outputs with paths known before the build, as 'rules.sign_plugin_outputs' is false"
        )
    if IMPURE_CACHE_FEATURE in added and KEY_ATTRIBUTE not in drv.attrs:
        raise RouteError(
            f"the plugin '{IMPURE_CACHE_FEATURE}' needs the attribute '{KEY_ATTRIBUTE}' in the derivation, the cache's name"
        )
    if CONTAINERFILE_FEATURE in added and SystemFeature.UID_RANGE not in drv.features:
        raise RouteError(
            f"the plugin '{CONTAINERFILE_FEATURE}' needs a derivation that requires the feature '{SystemFeature.UID_RANGE}'"
        )
    return added
