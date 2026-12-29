"""The plugin that reads rules, ``rules.plugin``. Apart from :mod:`~pynixd.plugins`, which each command loads."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel

from pynixd_store.builder.plugin import PluginError

from .plugins import find_callable
from .routes import RulePlugin
from .trusted_file import UntrustedFileError, check_trusted

if TYPE_CHECKING:
    from collections.abc import Callable

    from .config import PynixdSettings
    from .trusted_file import Owners


@dataclass(frozen=True, slots=True)
class ChosenRulePlugin:
    """``rules.plugin``, imported, with its options read, and not made yet."""

    factory: str
    make: Callable[..., Any]  # Any: `load` checks what it makes
    options: BaseModel
    unknown_settings: tuple[str, ...]
    """The options that ``allow_unknown_settings`` skipped."""

    def load(self, owners: Owners | None) -> RulePlugin:
        """The plugin. Raises :exc:`PluginError`, also for options that the plugin cannot use.

        Each option that is a path names what the plugin runs or reads, so nobody but *owners* may be able to change
        it (:mod:`~pynixd.trusted_file`); ``None`` does not ask.
        """
        for name, value in self.options:
            if owners is not None and isinstance(value, Path):
                try:
                    check_trusted(value, owners)
                except (OSError, UntrustedFileError) as e:
                    raise PluginError(f"rules.plugin.options.{name}: pynixd does not use '{value}': {e}") from e
        try:
            plugin = self.make(self.options)
        except Exception as e:
            raise PluginError(f"'{self.factory}' does not start: {type(e).__name__}: {e}") from e
        if not isinstance(plugin, RulePlugin):
            raise PluginError(f"'{self.factory}' made a {type(plugin).__name__}, which opens no rule")
        return plugin


def rule_plugin(settings: PynixdSettings) -> ChosenRulePlugin | None:
    """The plugin of ``rules.plugin``, or ``None`` without one: the second stage of the settings, since only the plugin
    knows its options.

    Raises :exc:`~pydantic.ValidationError` for options that are wrong, and :exc:`PluginError` for a class that is not
    there. pynixd does not start with either, as each build of a client that sends a rule would fail.
    """
    if (spec := settings.rules.plugin) is None:
        return None
    make = find_callable(spec.factory)
    model = getattr(make, "options_model", None)
    if not isinstance(model, type) or not issubclass(model, BaseModel):
        raise PluginError(f"'{spec.factory}' is no plugin for rules: it has no 'options_model'")
    # Here and not in `load` alone: the check of a host's settings does not load.
    if not callable(getattr(make, "open", None)):
        raise PluginError(f"'{spec.factory}' is no plugin for rules: it has no method 'open'")
    options, unknown = settings.read_part(spec.options, model, ("rules", "plugin", "options"))
    return ChosenRulePlugin(spec.factory, make, options, unknown)
