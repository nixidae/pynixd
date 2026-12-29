"""The plugin's one part: :class:`Nel`, and what each open rule holds."""

from __future__ import annotations

import dataclasses
import json
import os
import re
from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Final

import huggorm
from huggorm.aio import release_memory
from pydantic import BaseModel, ConfigDict, Field

from pynixd.routes import Facts

if TYPE_CHECKING:
    from pynixd.routes import Ask

LIB_VARIABLE: Final = "PYNIXD_NEL_LIB"
"""Names nixpkgs' ``lib`` when the options do not. The Nix package sets it."""

SETTINGS: Final = {
    # No environment, no clock, no search path, and no file but `lib`.
    "pure-eval": "true",
    # Pure evaluation alone still downloads what a rule names with its hash.
    "restrict-eval": "true",
    "allow-import-from-derivation": "false",
}
"""Nix's settings, for the whole process: nothing else in pynixd evaluates Nix."""

ARGUMENTS: Final = frozenset({"lib", *(each.name for each in dataclasses.fields(Facts))})
SHAPE: Final = "A rule is a function that names its arguments, such as '{ drv, lib }: { }'"

KEPT_HEAP: Final = 256 << 20
"""Bytes of Nix's heap that stay with pynixd after a rule. Measured: 300 rules one after the other stay at 104 MiB, and
one that kept 1.5 GiB left 700 MiB, which the collector alone gives back never."""

_COLOUR = re.compile(r"\x1b\[[0-9;]*m")


class RuleError(ValueError):
    """A rule that Nix refuses, in Nix's words; the text is for the client."""


class Options(BaseModel):
    """``rules.plugin.options``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    lib: Path = Field(default_factory=lambda: Path(os.environ.get(LIB_VARIABLE, "")))
    """nixpkgs' ``lib``, the directory. A rule reads no other file."""


class Nel:
    """The :class:`~pynixd.routes.RulePlugin` for Nix. Raises :exc:`ValueError` for a ``lib`` that is not there."""

    options_model: ClassVar[type[BaseModel]] = Options

    def __init__(self, options: Options) -> None:
        self._lib = options.lib
        if not (self._lib / "default.nix").is_file():
            raise ValueError(f"the option 'lib' of pynixd_nel is no directory with nixpkgs' lib: '{self._lib}'")
        for name, value in SETTINGS.items():
            huggorm.set_setting(name, value)

    @asynccontextmanager
    async def open(self, text: str) -> AsyncGenerator[Ask]:
        # The session ends each evaluation in it, and the thread, before it lets go.
        async with huggorm.AsyncSession("dummy://") as session:
            state = session.eval(session.store())
            mount = await state.mount(huggorm.filesystem_accessor(self._lib), "lib")
            try:
                rule = await state.eval_expr(text)
                await _check(rule)
                arguments = await state.eval_expr(
                    f'facts: builtins.fromJSON facts // {{ lib = import (builtins.storeDir + "/{await mount.path()}"); }}'
                )
            except huggorm.errors.NixError as error:
                raise RuleError(words(error)) from None

            async def ask(facts: Facts) -> object:
                try:
                    given = await arguments(await state.make_string(json.dumps(dataclasses.asdict(facts))))
                    # As Nix's `--arg`: the rule gets the arguments that it names.
                    return json.loads(await (await rule.apply_auto(given)).to_json())
                except huggorm.errors.NixError as error:
                    raise RuleError(words(error)) from None

            yield ask
        held = huggorm.gc_stats()
        if held["heap_size"] - held["unmapped_bytes"] > KEPT_HEAP:
            await release_memory()


async def _check(rule: huggorm.AsyncValue) -> None:
    """Refuse a rule that cannot be called, before the first derivation and in words about rules."""
    if (kind := await rule.type_name()) != "function":
        raise RuleError(f"this is a value of the type {kind}. {SHAPE}")
    if not (await rule.is_lambda() and await rule.has_formals()):
        raise RuleError(f"this function does not name its arguments. {SHAPE}")
    needs = set(await rule.formal_names()) - set(await rule.defaulted_formals()) - ARGUMENTS
    if needs:
        raise RuleError(f"the rule asks for {_quoted(needs)}, and a rule gets {_quoted(ARGUMENTS)}")


def _quoted(names: Iterable[str]) -> str:
    return " and ".join(f"'{name}'" for name in sorted(names))


def words(error: Exception) -> str:
    """Nix's message without its colours, which a log and a client's error print as they are."""
    return _COLOUR.sub("", str(error)).strip()
