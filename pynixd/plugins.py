"""Pluggable Python module loading for pynixd.

Imports Python modules from arbitrary filesystem paths without
writing .pyc files (sets ``sys.dont_write_bytecode`` during import).
Used by configuration-driven features such as log filtering and
future custom ranking or dynamic feature providers.

Consumers call ``import_plugin(path)`` and inspect the returned
module for the callables or attributes they need.

A derivation plugin (``pynixd_store.builder.plugin``) is a module on pynixd's
own path instead, named ``module:callable`` in the store's configuration:
``load_derivation_plugin``.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys
from typing import TYPE_CHECKING, Any

import structlog

from pynixd_store.builder import containerfile, impure_cache
from pynixd_store.builder.containerfile import ContainerfilePlugin
from pynixd_store.builder.impure_cache import ImpureCachePlugin
from pynixd_store.builder.plugin import DerivationPlugin, DerivationPlugins, PluginContext, PluginError

from .config import ContainerfilePluginSpec, ImpureCachePluginSpec, PythonPluginSpec

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping
    from pathlib import Path
    from types import ModuleType

    from .config import DerivationPluginSpec, RoutePluginSpec
    from .routes import OpenRule

log = structlog.get_logger(__name__)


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
            return ImpureCachePlugin(spec.cache_root or context.state_dir / "plugins" / impure_cache.FEATURE)
        case PythonPluginSpec():
            return load_derivation_plugin(spec.factory, spec.options, context)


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
    except ImportError as e:
        raise PluginError(f"cannot import the plugin module '{module_name}': {e}") from e
    make: Callable[..., Any] | None = getattr(module, attribute, None)
    if make is None or not callable(make):
        raise PluginError(f"the plugin module '{module_name}' has no callable '{attribute}'")
    return make


def load_route_plugin(spec: RoutePluginSpec) -> OpenRule:
    """What the factory of ``provisioning.route_plugin`` makes. Raises :exc:`PluginError`: pynixd does not start with a
    broken one, as each build of a client that sends a rule would fail."""
    opens: OpenRule = find_callable(spec.factory)(spec.options)
    if not callable(opens):
        raise PluginError(f"'{spec.factory}' made a {type(opens).__name__}, which opens no rule")
    return opens


def import_plugin(path: Path) -> ModuleType | None:
    """Import a Python module from an arbitrary filesystem path.

    Returns the imported module or ``None`` on failure.
    Uses ``spec_from_file_location`` so the module is not tied to
    ``sys.path``.  ``sys.dont_write_bytecode`` is set to ``True``
    during import to avoid leaving ``.pyc`` files.

    The module is registered under a fixed name (``pynixd_plugin``)
    so repeated calls replace the previous plugin.
    """
    spec = importlib.util.spec_from_file_location("pynixd_plugin", str(path))
    if spec is None or spec.loader is None:
        log.warning(
            "plugin_import_failed",
            path=str(path),
            reason="spec_from_file_location failed",
        )
        return None

    module = importlib.util.module_from_spec(spec)

    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    except Exception:
        log.warning("plugin_import_failed", path=str(path), exc_info=True)
        return None
    finally:
        sys.dont_write_bytecode = False

    return module
