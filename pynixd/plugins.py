"""Pluggable Python module loading for pynixd.

``import_plugin`` imports a Python file that the settings name, such as a log
filter. The caller looks in the module for what it needs.

A derivation plugin (``pynixd_store.builder.plugin``) is a module on pynixd's
own path instead, named ``module:callable`` in the store's configuration:
``load_derivation_plugin``.
"""

from __future__ import annotations

import importlib
import importlib.abc
import importlib.util
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final

import structlog

from pynixd_store.builder import containerfile, impure_cache
from pynixd_store.builder.containerfile import ContainerfilePlugin
from pynixd_store.builder.extra import ExtraPath, ExtraPlugin
from pynixd_store.builder.impure_cache import ImpureCachePlugin
from pynixd_store.builder.plugin import DerivationPlugin, DerivationPlugins, PluginContext, PluginError
from pynixd_store.builder.tree_bucket import Programs, TreeBucket
from pynixd_store.store_layout import DEFAULT_STORE_DIR

from . import metrics
from .config import ContainerfilePluginSpec, ExtraPluginSpec, ImpureCachePluginSpec, PythonPluginSpec
from .trusted_file import Owners, UntrustedFileError, open_trusted_directory, read_trusted

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping
    from types import ModuleType

    from .config import DerivationPluginSpec, ImpureCacheBucketSpec

log = structlog.get_logger(__name__)

MAX_PLUGIN_BYTES: Final = 1 << 20


def derivation_plugins(specs: Iterable[DerivationPluginSpec], context: PluginContext) -> DerivationPlugins:
    """The derivation plugins a store's :attr:`derivation_plugins` names, loaded. Raises :exc:`PluginError`."""
    return DerivationPlugins.of(_derivation_plugin(spec, context) for spec in specs)


def _derivation_plugin(spec: DerivationPluginSpec, context: PluginContext) -> DerivationPlugin:
    match spec:
        case ContainerfilePluginSpec():
            return ContainerfilePlugin(
                spec.cache_dir or context.state_dir / "plugins" / containerfile.FEATURE, spec.cache_max_bytes
            )
        case ImpureCachePluginSpec():
            trees = None if spec.bucket is None else tree_bucket(spec.bucket)
            return ImpureCachePlugin(spec.cache_root or context.state_dir / "plugins" / impure_cache.FEATURE, trees)
        case ExtraPluginSpec():
            paths = tuple(ExtraPath(path.source, path.target, path.write) for path in spec.paths)
            return ExtraPlugin(
                spec.name,
                context.state_dir / "plugins" / "extra",
                _open_source,
                MappingProxyType(dict(spec.env)),
                paths,
            )
        case PythonPluginSpec():
            return load_derivation_plugin(spec.factory, spec.options, context)


def tree_bucket(spec: ImpureCacheBucketSpec) -> TreeBucket:
    # botocore takes ~90 ms to import: only a store with such a bucket pays it.
    from .tree_objects import S3Trees  # noqa: PLC0415 -- as above

    return TreeBucket(S3Trees(spec.url), Programs.found(), metrics.observe_tree)


def closed_buckets(plugins: DerivationPlugins) -> frozenset[str]:
    """The names of the buckets that *plugins* keep their trees in."""
    return frozenset(
        plugin.trees.bucket.name.lower()
        for plugin in plugins.by_feature.values()
        if isinstance(plugin, ImpureCachePlugin) and plugin.trees is not None
    )


def _open_source(path: Path, make: bool) -> int:
    """A directory of the host for a build. It runs in a worker thread."""
    try:
        return open_trusted_directory(path, Owners.of_this_process(DEFAULT_STORE_DIR), make=make)
    except UntrustedFileError as e:
        raise PluginError(str(e)) from e


def load_derivation_plugin(factory: str, options: Mapping[str, Any], context: PluginContext) -> DerivationPlugin:
    """The derivation plugin that *factory*, ``module:callable``, makes from *options* (JSON, the plugin's own shape).

    Raises :exc:`PluginError` for a factory that is not there or that makes something else, so that a store with a
    broken plugin does not start: a store that starts without it would refuse the plugin's builds instead.
    """
    plugin = find_callable(factory)(options, context)
    if not isinstance(plugin, DerivationPlugin):
        raise PluginError(f"'{factory}' made a {type(plugin).__name__}, not a derivation plugin")
    return plugin


def find_callable(factory: str) -> Callable[..., Any]:  # Any: the caller checks what the plugin's factory makes
    """The callable that *factory*, ``module:callable``, names on pynixd's path; raises :exc:`PluginError`."""
    module_name, sep, attribute = factory.partition(":")
    if not sep or not module_name or not attribute:
        raise PluginError(f"the plugin factory '{factory}' is not 'module:callable'")
    try:
        module = importlib.import_module(module_name)
    except Exception as e:
        raise PluginError(f"cannot import the plugin module '{module_name}': {type(e).__name__}: {e}") from e
    make: Callable[..., Any] | None = getattr(module, attribute, None)
    if make is None or not callable(make):
        raise PluginError(f"the plugin module '{module_name}' has no callable '{attribute}'")
    return make


class _Checked(importlib.abc.InspectLoader):
    """Runs the text that was checked, and not what the file holds later. It reads and writes no ``.pyc`` file."""

    def __init__(self, text: bytes) -> None:
        self._text = text

    def get_source(self, fullname: str) -> str:
        del fullname
        return importlib.util.decode_source(self._text)


def import_plugin(path: Path, owners: Owners) -> ModuleType | None:
    """The Python file *path* as a module, or ``None`` when it fails or when somebody else than *owners* can change it.

    It runs in this process, so the check is the one of a rule (:mod:`~pynixd.trusted_file`). The module has a fixed
    name, ``pynixd_plugin``.
    """
    try:
        text = read_trusted(Path.cwd() / path, owners, max_bytes=MAX_PLUGIN_BYTES)
        spec = importlib.util.spec_from_loader("pynixd_plugin", _Checked(text), origin=str(path))
        if spec is None or spec.loader is None:
            raise ImportError(f"no loader for '{path}'")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    except UntrustedFileError as error:
        log.warning("plugin_refused", path=str(path), reason=str(error))
        return None
    except Exception:
        log.warning("plugin_import_failed", path=str(path), exc_info=True)
        return None
    return module
