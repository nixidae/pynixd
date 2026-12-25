"""C trees that Siso builds in a `reapi` derivation (`siso_builder.py`)."""

from __future__ import annotations

import dataclasses
import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from reapi_guest import Pynixd
    from vivarium_runner.control import CommandResult


@dataclasses.dataclass
class Session:
    pynixd: Pynixd
    settings: dict[str, str]

    async def build(self, name: str, files: dict[str, str], *, extra: str = "", cc: str = "") -> CommandResult:
        tree = f"/root/trees/{name}"
        vm = self.pynixd.vm
        await vm.files.make_directory(tree)
        where = " ".join(sorted({f"{tree}/{file}".rpartition("/")[0] for file in files}))
        writes = "".join(f"cat > {tree}/{file} <<'C'\n{text}C\n" for file, text in files.items())
        await vm.succeed(f"mkdir -p {where}\n{writes}")
        tools = self.settings
        path = "builtins.storePath"
        expr = f"""
          derivation {{
            name = "{name}"; system = "x86_64-linux";
            builder = "${{{path} "{tools["python"]}"}}/bin/python3";
            args = [ ({path} "{tools["builder"]}") ];
            src = builtins.path {{ path = {tree}; name = "{name}-source"; }};
            siso = {path} "{tools["siso"]}";
            cc = {cc or f'{path} "{tools["cc"]}"'};
            requiredSystemFeatures = [ "reapi" ];
            {extra}
          }}
        """
        await vm.succeed(f"cat > {tree}.nix <<'NIX'\n{expr}\nNIX")
        return await vm.execute(
            f"nix build --store '{self.pynixd.url}' --impure --no-link --print-out-paths --print-build-logs --file {tree}.nix",
            timeout=300,
            label=name,
        )

    async def compiled(self, name: str, files: dict[str, str], *, extra: str = "") -> set[str]:
        """The objects that were not in the cache."""
        built = await self.build(name, files, extra=extra)
        if built.returncode != 0:
            raise RuntimeError(built.stdout + built.stderr)
        text = (
            await self.pynixd.vm.files.read_text(f"{self.pynixd.store}{built.stdout.strip()}/compiles.json")
        ).rstrip("\n")
        return {name.removeprefix("obj/") for name, cached in json.loads(text).items() if not cached}
