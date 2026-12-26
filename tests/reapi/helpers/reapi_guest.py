"""A daemonless pynixd that serves REAPI, in a guest, over a store on a disk of its own."""

from __future__ import annotations

import dataclasses
import json
import re
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any, Final

from vivarium_runner import FileKind

if TYPE_CHECKING:
    from vivarium_runner import Machine, Machines
    from vivarium_runner.control import CommandResult

DISK: Final = "/dev/disk/by-id/virtio-store"
MOUNT: Final = "/mnt/reapi"


@dataclasses.dataclass(frozen=True, slots=True)
class Arm:
    """One build of one client (`clients/default.nix`)."""

    client: str
    name: str
    drv: str
    """The attributes of the derivation, as JSON. The file's closure is what the derivation reads."""
    local: str
    ran: str
    """A file of the first outputs of the actions it is to run."""
    outputs: dict[str, str]
    """What `ran` calls an output that the client calls otherwise."""


def arms(vms: Machines) -> list[Arm]:
    return [
        Arm(client, arm["name"], arm["drv"], arm["local"], arm["ran"], of["outputs"])
        for client, of in vms.settings["clients"].items()
        for arm in of["arms"]
    ]


@dataclasses.dataclass(frozen=True, slots=True)
class Session:
    """What the server did for one build."""

    built: tuple[str, ...]
    failed: tuple[str, ...]


@dataclasses.dataclass(frozen=True, slots=True)
class Pynixd:
    vm: Machine
    name: str

    @property
    def store(self) -> str:
        return f"{MOUNT}/{self.name}"

    @property
    def unit(self) -> str:
        return f"reapi-{self.name}"

    @property
    def url(self) -> str:
        return f"unix:///run/reapi/{self.name}.sock?root={self.store}"

    async def start(
        self,
        *,
        nix: str,
        runner: str,
        builds: int = 1,
        features: str = "reapi",
        local: dict[str, Any] | None = None,  # the store's settings, as *more*
        more: dict[str, Any] | None = None,  # pynixd's own JSON, passed through untouched
    ) -> None:
        """*builds* is the number of build slots. An action runs in the slot of the build that waits for it."""
        config: dict[str, Any] = {
            "stores": {
                "local": {
                    "type": "local-socket",
                    "store_path": self.store,
                    "nix_bin": f"{nix}/bin/nix",
                    "monitor": False,
                    "probe": False,
                    "managed": True,
                    "max_connections": builds + 1,
                    "transfer_connections": 1,
                    **(local or {}),
                }
            },
            "ranking": {"min_free_bytes": 0},
            "unix_path": f"/run/reapi/{self.name}.sock",
            "ssh_port": None,
            "http_port": None,
            "reapi": {"runner": f"{runner}/bin/pynixd-reapi-runner"},
            **(more or {}),
        }
        await self.vm.succeed(
            f"mkdir -p {MOUNT} /run/reapi && "
            f"{{ mountpoint -q {MOUNT} || {{ mkfs.ext4 -q -F {DISK} && mount {DISK} {MOUNT}; }}; }}"
        )
        await self.vm.files.set_mode("/artifacts", 0o777)
        await self.vm.files.make_directory(self.store)
        await self.vm.files.write_text(f"/run/reapi/{self.name}.json", json.dumps(config))
        await self.vm.succeed(
            f"systemd-run --unit {self.unit} --setenv PATH=/run/current-system/sw/bin "
            f"--setenv NIX_CONFIG='system-features = {features}' "
            f"--setenv PYNIXD_CONFIG=/run/reapi/{self.name}.json --setenv PYNIXD_LOG_LEVEL=INFO "
            f"--setenv XDG_STATE_HOME=/var/lib/{self.unit} /run/current-system/sw/bin/pynixd daemon"
        )
        await self.vm.files.wait(f"/run/reapi/{self.name}.sock", FileKind.SOCKET, timeout=60)
        await self.copy(runner)

    async def keep_log(self) -> None:
        await self.vm.execute(f"journalctl --unit {self.unit} --output cat > /artifacts/pynixd-{self.name}.log")

    async def copy(self, *paths: str) -> None:
        await self.vm.succeed(f"nix copy --no-check-sigs --to '{self.url}' {' '.join(paths)}", timeout=900)

    async def build(self, name: str, drv: str) -> CommandResult:
        """Build the derivation whose attributes the JSON file *drv* holds. The file's closure is what it reads."""
        await self.copy(drv)
        at = f"/root/{self.name}-{name}.nix"
        expr = f"""
          derivation (builtins.fromJSON (builtins.unsafeDiscardStringContext (builtins.readFile {drv}))
            // {{ inputs = builtins.storePath "{drv}"; }})
        """
        await self.vm.files.write_text(at, expr)
        return await self.vm.execute(
            # Not all of it: a guest that answers with tens of megabytes stops to answer (nixidae/nixidae#1178).
            f"nix build --store '{self.url}' --impure --no-link --print-out-paths --print-build-logs --file {at} "
            f"2> /artifacts/{self.name}-{name}.log; "
            f"rc=$?; tail -c 200000 /artifacts/{self.name}-{name}.log >&2; exit $rc",
            # A first build of curl ends 12 to 14 actions a minute on a busy 16-core host.
            timeout=1200,
            label=name,
        )

    async def session(self, arm: Arm) -> Session:
        of = f"-reapi-{arm.client}-{arm.name}-0.drv"
        # Only this build's: the guest's agent stops answering after tens of megabytes (nixidae/nixidae#1178).
        quoted = re.escape(f'{of}"')
        lines = await self.vm.units.messages(self.unit, f'"reapi_action".*{quoted}|{quoted}.*"reapi_action"')
        events = [event for line in lines if str((event := json.loads(line)).get("session")).endswith(of)]
        names = [PurePosixPath(event["output"]).name.replace(".pic.", ".") for event in events if event["built"]]
        return Session(
            built=tuple(arm.outputs.get(name, name) for name in names),
            failed=tuple(event["output"] for event in events if event["exit_code"]),
        )

    async def ran(self, arm: Arm) -> tuple[str, ...]:
        return tuple((await self.vm.files.read_text(arm.ran)).split())

    async def check(self, arm: Arm, ran: tuple[str, ...]) -> list[str]:
        """What is wrong with the arm, when *ran* are the first outputs of the actions it is to run."""
        built = await self.build(f"{arm.client}-{arm.name}", arm.drv)
        if built.returncode:
            return [f"{arm.client}: {arm.name}: the build failed\n{built.stderr[-8000:]}"]
        did = await self.session(arm)
        print(f"{arm.client} {arm.name}: built {sorted(did.built)}")
        wrong = []
        if sorted(did.built) != sorted(ran):
            wrong.append(f"{arm.client}: {arm.name}: built {sorted(did.built)}, not {sorted(ran)}")
        if did.failed:
            wrong.append(f"{arm.client}: {arm.name}: failed {did.failed}")
        differ = await self.vm.execute(f"diff --recursive --brief {self.store}{built.stdout.strip()} {arm.local}")
        if differ.returncode:
            text = f"{differ.stdout}{differ.stderr}"
            wrong.append(f"{arm.client}: {arm.name}: not the output of a build without a server\n{text}")
        return wrong


def first(vms: Machines) -> Pynixd:
    return Pynixd(vms["machine"], "first")


def second(vms: Machines) -> Pynixd:
    return Pynixd(vms["machine"], "second")
