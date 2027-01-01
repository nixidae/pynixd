"""EC2 spot instances as a provider: builders on AWS. nixidae/nixidae#1198.

botocore resolves the credentials, serializes each call, signs it and parses
the answer; aiohttp carries the request, so no call blocks the loop. A machine
boots a stock image, and its user data installs pynixd from the installer
tarball and registers it as a builder through the join ticket.

Every resource a launch makes (instance, volume, network interface, spot
request) carries the launch's tags plus :attr:`resource_tags`, so one tag finds
everything to remove. A launch makes nothing that outlives its instance, except
a template's kept store volume, which carries :data:`STORE_VOLUME_TAG` instead and
lives until someone deletes it (``docs/design/remembered-store.md``).
"""

from __future__ import annotations

import base64
import dataclasses
import datetime
import hashlib
import itertools
import json
from typing import TYPE_CHECKING, Any, Final, NamedTuple

import aiohttp
import anyio
import anyio.to_thread
import structlog
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.exceptions import BotoCoreError
from botocore.parsers import create_parser
from botocore.serialize import create_serializer
from botocore.session import Session

from .. import ca_trust
from ..end_notice import EC2
from .provider import OWNER_TAG, Machine, MachineState, NoCapacity, NotFound, ProviderError, StillHeld

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from botocore.credentials import Credentials
    from botocore.model import ServiceModel

    from ..config import Ec2Settings, Ec2StoreVolumeSettings, Ec2TemplateSettings

log = structlog.get_logger(__name__)

type Wire = dict[str, Any]
"""A call's parameters or answer, in botocore's shape: the service model types it, not Python."""

_STATES: Final = {
    "pending": MachineState.PENDING,
    "running": MachineState.RUNNING,
    "shutting-down": MachineState.ENDED,
    "terminated": MachineState.ENDED,
    "stopping": MachineState.ENDED,
    "stopped": MachineState.ENDED,
}
_BILLED: Final = frozenset({"stopping", "stopped"})
"""States that build nothing and still keep the instance's volume: the launch says ``terminate`` on shutdown and on
interruption, so only someone's hand stops one."""

NO_CAPACITY: Final = frozenset(
    {
        "InsufficientInstanceCapacity",
        "InsufficientCapacity",
        "InsufficientHostCapacity",
        "MaxSpotInstanceCountExceeded",
        "SpotMaxPriceTooLow",
        "VcpuLimitExceeded",
        "InsufficientFreeAddressesInSubnet",
        # The zone has no room for the new volume.
        "InsufficientVolumeCapacity",
        # The instance type does not exist in the subnet's zone.
        "Unsupported",
    }
)
"""Error codes that say "not this type here now": the launch tries its next :class:`Place`."""

ACCOUNT_LIMIT: Final = frozenset({"MaxSpotInstanceCountExceeded", "VcpuLimitExceeded"})
"""The codes of :data:`NO_CAPACITY` that another zone does not change."""

NO_VOLUME: Final = frozenset({"VolumeLimitExceeded", "MaxIOPSLimitExceeded"})
"""The account has no room for a new volume: a type with a disk of its own needs none."""

NO_SUBNET: Final = "No default subnet for availability zone"
"""EC2's words when the default VPC does not reach the zone. AWS documents no code for it."""

PRICES_FRESH_SECONDS: Final = 600.0
PRICES_WAIT_SECONDS: Final = 5.0
"""The longest that a launch waits for the prices: an edit of a big build takes about 100 s in all."""
TRY_SECONDS: Final = 20.0
"""How long one launch begins new RunInstances calls: the provisioner does nothing else meanwhile, for any pool. A
refused call takes 0.8 s (2026-12-31)."""

SPOT_NOTICE_SECONDS: Final = 120.0
"""EC2 gives a spot instance two minutes from ``marked-for-termination`` to its end."""

TICKET_PATH: Final = "/etc/pynixd/join-ticket.json"

STORE_VOLUME_TAG: Final = "pynixd-store-volume"
"""On a store volume: ``<owner>/<template>``, how the provider finds it. Not a launch tag, which root disks carry."""
STORE_VOLUME_ID_TAG: Final = "pynixd-store-volume-id"
"""On an instance launched with a store volume: the volume's id, which :meth:`Ec2Provider.converge` attaches."""
STORE_VOLUME_DEVICE: Final = "/dev/sdf"
"""The name AttachVolume takes; a Nitro instance shows the volume as NVMe, found by its serial (:func:`store_device`)."""
ATTACH_POLL_SECONDS: Final = 5.0
"""How soon to look again while an instance waits for its store volume: it boots in seconds, and waits for it."""

_TIMEOUT: Final = aiohttp.ClientTimeout(total=60)


class ApiError(ProviderError):
    """EC2 answered with an error code."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code


def machine(instance: Mapping[str, Any], notice: float | None = None) -> Machine:  # noqa: ANN401 -- botocore's parsed Instance
    """A machine from DescribeInstances' or RunInstances' ``Instance``."""
    reason: Mapping[str, Any] = instance.get("StateReason") or {}
    return Machine(
        provider_id=str(instance["InstanceId"]),
        state=_STATES.get(str(instance["State"]["Name"]), MachineState.ENDED),
        billed=str(instance["State"]["Name"]) in _BILLED,
        tags={str(tag["Key"]): str(tag["Value"]) for tag in instance.get("Tags") or []},
        notice=notice,
        # The first hour of a Linux spot instance that AWS takes back is free, and one that we end costs its seconds.
        free_when_interrupted=True,
        error=str(reason["Message"]) if reason.get("Message") else None,
    )


def notice_of(request: Mapping[str, Any]) -> float | None:  # noqa: ANN401 -- botocore's parsed SpotInstanceRequest
    """When a spot request's instance ends, from its status, or ``None`` when nothing ends it."""
    status: Mapping[str, Any] = request.get("Status") or {}
    if status.get("Code") != "marked-for-termination":
        return None
    return float(status["UpdateTime"].timestamp()) + SPOT_NOTICE_SECONDS


def store_device(volume_id: str) -> str:
    """The device of an attached EBS volume on a Nitro instance: its NVMe serial is the id without the dash."""
    return f"/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_{volume_id.replace('-', '')}"


INSTANCE_STORE = "/dev/disk/by-id/nvme-Amazon_EC2_NVMe_Instance_Storage_*"
"""The instance's own NVMe disks, as udev names them. They are empty at each launch."""


NEW_VOLUME: Final = "/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_vol*"
"""Every EBS disk of the instance, the root disk too: the bootstrap takes the one that is empty."""

CLOSE_METADATA: Final = """\
table inet pynixd_metadata {
  chain output {
    type filter hook output priority 0; policy accept;
    ip daddr 169.254.169.254 meta skuid != 0 reject
  }
}
"""
"""Only root reaches the metadata service: it serves the role's credentials and the user data with the join ticket. A
build runs under its own user, and one with network shares the machine's network. The address has no IPv6 twin here: an
instance gets that one only when its launch asks for it."""


def store_install_flags(volume: Ec2StoreVolumeSettings) -> list[str]:
    """The installer's flags for a builder on a kept store volume: it collects garbage and stops cleanly at the notice."""
    return [
        "--gc-max-age", str(volume.gc_max_age),
        "--gc-target-usage", str(volume.gc_target_usage),
        "--gc-high-watermark", str(volume.gc_high_watermark),
        "--spot-notice",
    ]  # fmt: skip


def on_own_disk(template: Ec2TemplateSettings, largest_disk: int | None) -> bool:
    """Whether ``/nix`` goes on the machine's own disk, whose size in bytes is *largest_disk*; ``None``: none is known.

    ``docs/design/store-by-machine.md``.
    """
    if not template.instance_store or template.store_volume is None:
        return template.instance_store
    return largest_disk is not None and largest_disk >= template.store_volume.size_gib * 2**30


class Place(NamedTuple):
    """Where a launch may start a machine. Without a zone, EC2 picks one."""

    instance_type: str
    zone: str | None = None
    price: float | None = None
    """The spot price in $ an hour, as the last answer said."""


class Refusal(NamedTuple):
    place: Place
    code: str
    message: str

    @property
    def no_subnet(self) -> bool:
        return NO_SUBNET in self.message


def places(types: Sequence[str], prices: Mapping[str, Mapping[str, float]]) -> list[Place]:
    """Where to try *types*, in rounds: each in its cheapest zone, then each in its second cheapest one, and so on.

    Not all zones of a type at once: its dear zone can cost three times as much as the next type's cheap one. A type with
    no price keeps its position in the first round. ``docs/design/launch-by-price.md``.
    """
    by_type = [
        [Place(one, zone, price) for zone, price in sorted(prices.get(one, {}).items(), key=lambda at: (at[1], at[0]))]
        or [Place(one)]
        for one in types
    ]
    return [place for turn in itertools.zip_longest(*by_type) for place in turn if place is not None]


def newest_prices(types: Sequence[str], rows: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, float]]:  # noqa: ANN401 -- botocore's parsed SpotPrice
    """By type and zone, the price of its newest row, from DescribeSpotPriceHistory's ``SpotPriceHistory``. Each of
    *types* has an entry, an empty one when no zone offers it."""
    found: dict[str, dict[str, float]] = {one: {} for one in types}
    for row in sorted(rows, key=lambda one: one["Timestamp"]):
        found.setdefault(str(row["InstanceType"]), {})[str(row["AvailabilityZone"])] = float(row["SpotPrice"])
    return found


def largest_disks(types: Sequence[Mapping[str, Any]]) -> dict[str, int]:  # noqa: ANN401 -- botocore's parsed InstanceTypeInfo
    """By type, the bytes of its largest own disk, 0 without one, from DescribeInstanceTypes' ``InstanceTypes``."""
    return {
        str(one["InstanceType"]): max(
            (int(disk["SizeInGB"]) * 10**9 for disk in (one.get("InstanceStorageInfo") or {}).get("Disks") or []),
            default=0,
        )
        for one in types
    }


def bootstrap(
    ticket: str, template: Ec2TemplateSettings, volume_id: str | None = None, *, own_disk: bool | None = None
) -> str:
    """The user data: a Python script cloud-init runs as root on the stock image.

    It never prints the ticket: cloud-init's output reaches the console, which the API serves.
    A failure, or a set-up that outlasts :attr:`bootstrap_deadline`, powers the machine off, so a
    machine that never registers costs no more than that.

    With *volume_id*, it waits for the controller to attach the store volume, makes a file system on it if it has
    none, and mounts it at ``/nix`` before the installer runs (``docs/design/remembered-store.md``). With *own_disk*
    (:func:`on_own_disk`; ``None``: as :attr:`instance_store` says), the same with the instance's own disk, and with a
    store volume that is not kept, with the one EBS disk that is empty.

    It closes the metadata service for all but root. Where it cannot, a machine with a role powers off.
    """
    own_disk = template.instance_store if own_disk is None else own_disk
    new_volume = not own_disk and template.store_volume is not None and not template.store_volume.keep
    store_ends = new_volume or own_disk
    device: str | None
    if volume_id is not None:
        device = store_device(volume_id)
    elif new_volume:
        device = NEW_VOLUME
    else:
        device = INSTANCE_STORE if own_disk else None
    store_flags = (
        [] if volume_id is None or template.store_volume is None else store_install_flags(template.store_volume)
    )
    return f"""#!/usr/bin/env python3
import glob, hashlib, json, os, subprocess, sys, tempfile, time, urllib.request

TICKET = {ticket!r}
URL = {template.installer!r}
SHA256 = {template.installer_sha256!r}
IDLE = {template.idle_poweroff!r}
DEADLINE = {template.bootstrap_deadline!r}
LIFETIME = {template.max_lifetime!r}
STORE_DEVICE = {device!r}
STORE_FLAGS = {store_flags!r}
KVM = {template.nested_virtualization!r}
NEW_VOLUME = {new_volume!r}
STORE_ENDS = {store_ends!r}
ROLE = {template.instance_profile!r}
CLOSE_METADATA = {CLOSE_METADATA!r}


class InstallerMismatch(Exception):
    pass


def poweroff():
    subprocess.run(["systemctl", "poweroff"], check=False)


def close_metadata():
    try:
        subprocess.run(["nft", "-f", "-"], input=CLOSE_METADATA, text=True, check=True)
    except (OSError, subprocess.CalledProcessError) as error:
        if ROLE is not None:
            raise
        print(f"pynixd-bootstrap: builds can read the metadata service: {{type(error).__name__}}", file=sys.stderr)


def is_empty(device):
    # blkid exits 2 when it finds neither a file system nor a partition table.
    return subprocess.run(["blkid", "-p", device], stdout=subprocess.DEVNULL).returncode == 2


def store_disks(pattern):
    # udev gives a disk several names, and each partition one: Ubuntu's root disk has a partition with no file system.
    disks = sorted({{os.path.realpath(name) for name in glob.glob(pattern) if "-part" not in name}})
    return [disk for disk in disks if is_empty(disk)] if NEW_VOLUME else disks


def mount_store(pattern):
    # The controller attaches the volume once this machine runs; the bootstrap deadline bounds the wait.
    while not (found := store_disks(pattern)):
        time.sleep(1)
    if NEW_VOLUME and len(found) > 1:
        raise RuntimeError(f"several empty disks: {{found}}")
    device = found[0]
    if is_empty(device):
        subprocess.run(["mkfs.xfs", "-L", "nix", device], check=True)
    os.makedirs("/nix", exist_ok=True)
    subprocess.run(["mount", "-o", "noatime", device, "/nix"], check=True)


try:
    # First, and never stopped: a timer that fails to arm powers the machine off below.
    subprocess.run(
        ["systemd-run", "--unit=pynixd-max-lifetime", f"--on-active={{LIFETIME:.0f}}s", "systemctl", "poweroff"],
        check=True,
    )
    subprocess.run(
        ["systemd-run", "--unit=pynixd-bootstrap-deadline", f"--on-active={{DEADLINE:.0f}}s", "systemctl", "poweroff"],
        check=True,
    )
    close_metadata()
    ticket = json.loads(TICKET)
    os.makedirs("/etc/pynixd", exist_ok=True)
    fd = os.open({TICKET_PATH!r}, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as out:
        out.write(TICKET)
    initiator = {{"join_ticket": {TICKET_PATH!r}, "system_features": ticket["system_features"]}}
    if ticket.get("max_jobs") is not None:
        initiator["max_jobs"] = ticket["max_jobs"]
    with open("/etc/pynixd/reverse-initiator.json", "w") as out:
        json.dump(initiator, out)
    with open("/etc/pynixd/extra-nix.conf", "w") as out:
        if ticket["system_features"]:
            out.write("extra-system-features = " + " ".join(ticket["system_features"]) + "\\n")
        if STORE_ENDS:
            # The store ends with this machine, so a flush protects nothing, and each path would wait for the disk.
            out.write("fsync-metadata = false\\n")
            # Nor does shared disk space pay: 538 inputs took 12 s with it and 6.6 s without (nixidae/nixidae#2478).
            # A later line wins over the installer's own.
            out.write("auto-optimise-store = false\\n")
    # Only with plugins: an installer older than `--derivation-plugins` still sets up a pool without them.
    plugins = []
    if ticket.get("derivation_plugins"):
        with open("/etc/pynixd/derivation-plugins.json", "w") as out:
            json.dump(ticket["derivation_plugins"], out)
        plugins = ["--derivation-plugins", "/etc/pynixd/derivation-plugins.json"]
    if KVM:
        # Ubuntu gives the device to the group `kvm`, and a build user is not in it.
        with open("/etc/udev/rules.d/99-pynixd-kvm.rules", "w") as out:
            out.write('KERNEL=="kvm", MODE="0666"\\n')
        subprocess.run(["udevadm", "control", "--reload"], check=True)
        subprocess.run(["modprobe", "kvm_intel"], check=True)
        os.chmod("/dev/kvm", 0o666)
    if STORE_DEVICE is not None:
        mount_store(STORE_DEVICE)
    # The whole file before the first byte is unpacked. It has no name, so no other process can change it.
    with tempfile.TemporaryFile(dir="/var/tmp") as tarball:
        digest = hashlib.sha256()
        with urllib.request.urlopen(URL, timeout=60) as response:
            while chunk := response.read(1 << 20):
                digest.update(chunk)
                tarball.write(chunk)
        if SHA256 is not None and digest.hexdigest() != SHA256:
            # Here, because the traceback often comes after the console closed.
            found = digest.hexdigest()
            print(f"pynixd-bootstrap: the installer's SHA-256 is {{found}}, not {{SHA256}}", file=sys.stderr, flush=True)
            raise InstallerMismatch
        tarball.seek(0)
        unzstd = subprocess.Popen(["zstd", "-dc"], stdin=tarball, stdout=subprocess.PIPE)
        untar = subprocess.Popen(["tar", "-x", "-C", "/"], stdin=unzstd.stdout)
        unzstd.stdout.close()
        if unzstd.wait() or untar.wait():
            raise RuntimeError("unpacking the installer failed")
    subprocess.run(
        [
            "/nix/.pynixd/install",
            "--reverse-initiator", "/etc/pynixd/reverse-initiator.json",
            "--extra-conf", "/etc/pynixd/extra-nix.conf",
            "--idle-poweroff", str(IDLE),
            *plugins,
            *STORE_FLAGS,
        ],
        check=True,
    )
    subprocess.run(["systemctl", "stop", "pynixd-bootstrap-deadline.timer"], check=False)
except BaseException as error:
    print(f"pynixd-bootstrap: {{type(error).__name__}}, powering off", file=sys.stderr)
    poweroff()
    raise
"""


def run_params(
    template: Ec2TemplateSettings,
    instance_type: str,
    tags: Mapping[str, str],
    user_data: str,
    token: str,
    zone: str | None = None,
    *,
    own_disk: bool = False,
) -> Wire:
    """RunInstances' parameters for one spot instance of *instance_type*, in *zone* when it names one. With *own_disk*,
    it gets no new volume for its store."""
    tag_list = [{"Key": key, "Value": value} for key, value in sorted(tags.items())]
    params: Wire = {
        "ImageId": template.image_id,
        "InstanceType": instance_type,
        "MinCount": 1,
        "MaxCount": 1,
        "ClientToken": token,
        "UserData": base64.b64encode(user_data.encode()).decode(),
        "InstanceInitiatedShutdownBehavior": "terminate",
        "InstanceMarketOptions": {
            "MarketType": "spot",
            "SpotOptions": {"SpotInstanceType": "one-time", "InstanceInterruptionBehavior": "terminate"},
        },
        "BlockDeviceMappings": [
            {
                "DeviceName": template.root_device,
                "Ebs": {"VolumeSize": template.root_gib, "VolumeType": "gp3", "DeleteOnTermination": True},
            }
        ],
        "MetadataOptions": {"HttpTokens": "required"},
        "TagSpecifications": [
            {"ResourceType": kind, "Tags": tag_list}
            for kind in ("instance", "volume", "network-interface", "spot-instances-request")
        ],
    }
    if (volume := template.store_volume) is not None and not volume.keep and not own_disk:
        params["BlockDeviceMappings"].append(
            {
                "DeviceName": STORE_VOLUME_DEVICE,
                "Ebs": {
                    "VolumeSize": volume.size_gib,
                    "VolumeType": "gp3",
                    "Iops": volume.iops,
                    "Throughput": volume.throughput,
                    "DeleteOnTermination": True,
                },
            }
        )
    if template.instance_profile is not None:
        params["IamInstanceProfile"] = {"Name": template.instance_profile}
    if template.nested_virtualization:
        params["CpuOptions"] = {"NestedVirtualization": "enabled"}
    if template.subnet_id is not None:
        params["SubnetId"] = template.subnet_id
    if zone is not None:
        params["Placement"] = {"AvailabilityZone": zone}
    if template.security_group_ids:
        params["SecurityGroupIds"] = list(template.security_group_ids)
    return params


def client_token(tags: Mapping[str, str], instance_type: str, zone: str | None = None) -> str:
    """RunInstances' idempotency token: a launch's tags are unique to it, so a retry starts no second machine.

    One per type and zone: EC2 refuses a token reused with other parameters. It protects within one place only, so a
    launch goes on to the next place after a refusal, never after a call without an answer.
    """
    text = json.dumps([sorted(tags.items()), instance_type, *([] if zone is None else [zone])])
    return hashlib.sha256(text.encode()).hexdigest()[:64]


def tag_filters(tags: Mapping[str, str]) -> list[Wire]:
    return [{"Name": f"tag:{key}", "Values": [value]} for key, value in sorted(tags.items())]


class Ec2Provider:
    name = "ec2"

    def __init__(self, settings: Ec2Settings) -> None:
        self._settings = settings
        self._session = Session(profile=settings.profile)
        self._model: ServiceModel = self._session.get_service_model("ec2")
        self._serializer = create_serializer(self._model.metadata["protocol"])
        self._parser = create_parser(self._model.metadata["protocol"])
        self._endpoint = settings.endpoint or f"https://ec2.{settings.region}.amazonaws.com/"
        self._credentials: Credentials | None = None
        self._http = aiohttp.ClientSession(timeout=_TIMEOUT)
        self._largest_disks: dict[str, int] = {}
        """By instance type (:func:`largest_disks`), what EC2 answered: it does not change."""
        self._prices: dict[str, dict[str, float]] = {}
        """By instance type and zone (:func:`newest_prices`), the last answer."""
        self._prices_at: dict[str, float] = {}
        """By instance type, when :attr:`_prices` got it, on anyio's clock."""

    async def _frozen(self) -> Any:  # noqa: ANN401 -- botocore's ReadOnlyCredentials, untyped in its stubs
        if self._credentials is None:
            # The chain may read files or ask the instance metadata service, which blocks.
            self._credentials = await anyio.to_thread.run_sync(self._session.get_credentials)
            if self._credentials is None:
                raise ProviderError(f"ec2: no AWS credentials for profile {self._settings.profile!r}")
        # A refreshable credential refreshes here, over the network.
        return await anyio.to_thread.run_sync(self._credentials.get_frozen_credentials)

    async def call(self, operation: str, params: Wire) -> Wire:
        """One EC2 API call: *params* and the answer in botocore's shape."""
        op = self._model.operation_model(operation)
        try:
            wire = self._serializer.serialize_to_request(params, op)
            request = AWSRequest(method="POST", url=self._endpoint, data=wire["body"], headers=wire["headers"])
            SigV4Auth(await self._frozen(), "ec2", self._settings.region).add_auth(request)
            prepared = request.prepare()
            async with self._http.post(
                self._endpoint, data=prepared.body, headers=dict(prepared.headers), ssl=await ca_trust.context()
            ) as response:
                body = await response.read()
                status = response.status
                headers = dict(response.headers)
        except (aiohttp.ClientError, OSError, TimeoutError, BotoCoreError) as error:
            raise ProviderError(f"ec2: {operation}: {error}") from error
        parsed: Wire = self._parser.parse({"status_code": status, "headers": headers, "body": body}, op.output_shape)
        if "Error" in parsed and parsed["Error"].get("Code"):
            raise ApiError(str(parsed["Error"]["Code"]), str(parsed["Error"].get("Message", "")))
        return parsed

    def _template(self, name: str) -> Ec2TemplateSettings:
        try:
            return self._settings.templates[name]
        except KeyError:
            raise NotFound(f"ec2: no template {name!r}") from None

    async def launch(self, template: str, tags: Mapping[str, str], user_data: str) -> Machine:
        spec = self._template(template)
        if spec.store_volume is None or not spec.store_volume.keep:
            return dataclasses.replace(await self._run(spec, tags, user_data), end_notice=EC2)
        # One with a kept volume powers off at the notice (:func:`store_install_flags`), and says nothing before.
        volume_id, zone = await self._store_volume(template, spec, tags)
        try:
            return await self._run(spec, tags, user_data, volume_id, zone)
        except NoCapacity as error:
            # Version 1: no wait for the volume's zone. A fresh store builds; it only lacks what the volume keeps.
            log.info("store_volume_skipped", template=template, volume=volume_id, zone=zone, error=str(error))
            return dataclasses.replace(await self._run(spec, tags, user_data), end_notice=EC2)

    async def _run(
        self,
        spec: Ec2TemplateSettings,
        tags: Mapping[str, str],
        user_data: str,
        volume_id: str | None = None,
        zone: str | None = None,
    ) -> Machine:
        """One instance of *spec*, set up to mount *volume_id*, in *zone*, or at the first of :func:`places` with
        capacity."""
        launch_tags = dict(tags) if volume_id is None else {**tags, STORE_VOLUME_ID_TAG: volume_id}
        prices: Mapping[str, Mapping[str, float]] = {}

        async def ask_prices() -> None:
            nonlocal prices
            prices = await self._prices_of(spec.instance_types)

        async with anyio.create_task_group() as asking:
            if zone is None and spec.subnet_id is None:
                asking.start_soon(ask_prices)
            disks = await self._disks_of(spec)
        order = (
            places(spec.instance_types, prices) if zone is None else [Place(one, zone) for one in spec.instance_types]
        )
        found = await self._first_free(spec, order, disks, launch_tags, user_data, volume_id)
        if not isinstance(found, Machine) and all(one.no_subnet for one in found):
            order = [Place(one) for one in spec.instance_types]
            found = await self._first_free(spec, order, disks, launch_tags, user_data, volume_id)
        if isinstance(found, Machine):
            return found
        why = "; ".join(
            f"{one.place.instance_type}{'' if one.place.zone is None else f' in {one.place.zone}'}: {one.message}"
            for one in found
        )
        # The prices name only zones that offer the type, so there it is not the zone that EC2 refuses.
        if all(one.place.price is not None and one.code == "Unsupported" for one in found):
            raise ProviderError(f"ec2: no zone can launch this template: {why}")
        raise NoCapacity(why)

    async def _first_free(
        self,
        spec: Ec2TemplateSettings,
        order: Sequence[Place],
        disks: Mapping[str, int],
        launch_tags: Mapping[str, str],
        user_data: str,
        volume_id: str | None,
    ) -> Machine | list[Refusal]:
        """The machine that the first of *order* with capacity starts, or why each one that was tried refused."""
        all_tags = {**self._settings.resource_tags, **launch_tags}
        until = anyio.current_time() + TRY_SECONDS
        refused: list[Refusal] = []
        full_types: set[str] = set()
        no_volumes = False
        for place in order:
            own_disk = on_own_disk(spec, disks.get(place.instance_type))
            new_volume = not own_disk and spec.store_volume is not None and not spec.store_volume.keep
            if place.instance_type in full_types or (no_volumes and new_volume):
                continue
            if refused and anyio.current_time() >= until:
                log.info("ec2_launch_out_of_time", tried=len(refused), places=len(order))
                break
            script = bootstrap(user_data, spec, volume_id, own_disk=own_disk)
            token = client_token(launch_tags, place.instance_type, place.zone)
            params = run_params(spec, place.instance_type, all_tags, script, token, place.zone, own_disk=own_disk)
            try:
                answer = await self.call("RunInstances", params)
            except ApiError as error:
                refusal = Refusal(place, error.code, str(error))
                if error.code not in NO_CAPACITY | NO_VOLUME and not (place.zone is not None and refusal.no_subnet):
                    raise
                log.info("ec2_no_capacity", instance_type=place.instance_type, code=error.code, zone=place.zone)
                refused.append(refusal)
                if error.code in ACCOUNT_LIMIT:
                    full_types.add(place.instance_type)
                no_volumes = no_volumes or error.code in NO_VOLUME
                continue
            instance = answer["Instances"][0]
            log.info(
                "ec2_launched",
                instance_type=place.instance_type,
                zone=(instance.get("Placement") or {}).get("AvailabilityZone"),
                expected_price=place.price,
            )
            if spec.instance_store and spec.store_volume is not None:
                log.info("ec2_store_place", instance_type=place.instance_type, place="disk" if own_disk else "volume")
            return machine(instance)
        return refused

    async def _prices_of(self, types: Sequence[str]) -> Mapping[str, Mapping[str, float]]:
        """The spot price now of each of *types* in each zone that offers it, or nothing when EC2 does not say: the
        launch then leaves the zone to EC2."""
        now = anyio.current_time()
        if any(now - self._prices_at.get(one, -PRICES_FRESH_SECONDS) >= PRICES_FRESH_SECONDS for one in types):
            why = f"no answer within {PRICES_WAIT_SECONDS:.0f} s"
            rows: list[Wire] | None = None
            # A start time gives the last change before it too, so this is the price now.
            params: Wire = {
                "InstanceTypes": sorted(set(types)),
                "ProductDescriptions": ["Linux/UNIX"],
                "StartTime": datetime.datetime.now(datetime.UTC),
            }
            try:
                # Before the limit: it may run in a thread, which no limit ends.
                await self._frozen()
                with anyio.move_on_after(PRICES_WAIT_SECONDS):
                    rows = await self._paged(
                        "DescribeSpotPriceHistory", params, lambda page: list(page.get("SpotPriceHistory") or [])
                    )
            except (ProviderError, BotoCoreError) as error:
                why = str(error)
            if rows is None:
                log.warning("ec2_prices_unknown", instance_types=list(types), error=why)
                return {}
            self._prices |= newest_prices(types, rows)
            self._prices_at |= dict.fromkeys(types, now)
        return {one: self._prices[one] for one in types}

    async def _disks_of(self, spec: Ec2TemplateSettings) -> Mapping[str, int]:
        """The largest own disk of each of *spec*'s types, asked only when the store's place depends on it.

        A type that is missing here gets the new volume, which works with every type, so a failed question fails no
        launch. The next launch asks again.
        """
        if not spec.instance_store or spec.store_volume is None:
            return {}
        if missing := [one for one in spec.instance_types if one not in self._largest_disks]:
            types: list[Wire] = []
            # A filter, not `InstanceTypes`: that refuses the whole question for one type the region does not have.
            params: Wire = {"Filters": [{"Name": "instance-type", "Values": missing}]}
            why: str | None = None
            try:
                while True:
                    answer = await self.call("DescribeInstanceTypes", params)
                    types += answer.get("InstanceTypes") or []
                    if not (following := answer.get("NextToken")):
                        break
                    params = {**params, "NextToken": following}
            except ProviderError as error:
                why = str(error)
            self._largest_disks |= largest_disks(types)
            if unknown := [one for one in missing if one not in self._largest_disks]:
                log.warning("ec2_machine_types_unknown", instance_types=unknown, error=why)
        return self._largest_disks

    async def _store_volume(self, template: str, spec: Ec2TemplateSettings, tags: Mapping[str, str]) -> tuple[str, str]:
        """The id and zone of *template*'s store volume, made in the subnet's zone the first time.

        :exc:`StillHeld` while another machine has it. Bare metal takes 4 to 6 minutes to end, and a machine that waits
        for the volume meanwhile is paid for, and powers off at its :attr:`bootstrap_deadline`. nixidae/nixidae#2414.
        """
        if spec.store_volume is None:
            raise ProviderError(f"ec2: template {template!r} has no store volume")
        key = f"{tags.get(OWNER_TAG, '')}/{template}"
        found = await self._paged(
            "DescribeVolumes",
            {"Filters": [{"Name": f"tag:{STORE_VOLUME_TAG}", "Values": [key]}]},
            lambda page: list(page["Volumes"]),
        )
        live = sorted(
            (one for one in found if one["State"] not in {"deleting", "deleted", "error"}),
            key=lambda one: str(one["VolumeId"]),
        )
        if len(live) > 1:
            log.warning("store_volume_several", key=key, volumes=[str(one["VolumeId"]) for one in live])
        if live and live[0]["State"] == "in-use":
            holders = ", ".join(str(one["InstanceId"]) for one in live[0].get("Attachments") or [])
            raise StillHeld(f"ec2: store volume {live[0]['VolumeId']} is attached to {holders or 'another machine'}")
        if live:
            return str(live[0]["VolumeId"]), str(live[0]["AvailabilityZone"])
        zone = await self._zone(spec)
        volume = spec.store_volume
        created = await self.call(
            "CreateVolume",
            {
                "AvailabilityZone": zone,
                "VolumeType": "gp3",
                "Size": volume.size_gib,
                "Iops": volume.iops,
                "Throughput": volume.throughput,
                # One per launch: a retry of this launch makes no second volume.
                "ClientToken": client_token(tags, "store-volume"),
                "TagSpecifications": [
                    {
                        "ResourceType": "volume",
                        "Tags": [
                            {"Key": k, "Value": v}
                            for k, v in sorted({**self._settings.resource_tags, STORE_VOLUME_TAG: key}.items())
                        ],
                    }
                ],
            },
        )
        log.info("store_volume_created", key=key, volume=created["VolumeId"], zone=zone, size_gib=volume.size_gib)
        return str(created["VolumeId"]), zone

    async def _zone(self, spec: Ec2TemplateSettings) -> str:
        """The zone a template's instances start in: its subnet's, or the region's first that needs no opt-in."""
        if spec.subnet_id is not None:
            answer = await self.call("DescribeSubnets", {"SubnetIds": [spec.subnet_id]})
            return str(answer["Subnets"][0]["AvailabilityZone"])
        answer = await self.call(
            "DescribeAvailabilityZones",
            {
                "Filters": [
                    {"Name": "state", "Values": ["available"]},
                    {"Name": "opt-in-status", "Values": ["opt-in-not-required"]},
                    {"Name": "zone-type", "Values": ["availability-zone"]},
                ]
            },
        )
        zones = sorted(str(one["ZoneName"]) for one in answer["AvailabilityZones"])
        if not zones:
            raise ProviderError("ec2: the region offers no availability zone")
        return zones[0]

    async def converge(self, machines: Sequence[Machine]) -> float | None:
        """Attach each store volume to its instance once the instance runs and the volume is free."""
        wanted = {
            m.tags[STORE_VOLUME_ID_TAG]: m
            for m in machines
            if STORE_VOLUME_ID_TAG in m.tags and m.state is not MachineState.ENDED
        }
        if not wanted:
            return None
        try:
            volumes = await self._paged(
                "DescribeVolumes", {"VolumeIds": sorted(wanted)}, lambda page: list(page["Volumes"])
            )
        except ApiError as error:
            if error.code != "InvalidVolume.NotFound":
                raise
            # Someone deleted it: the instance waits out its bootstrap deadline and the provisioner relaunches.
            log.warning("store_volume_missing", volumes=sorted(wanted), error=str(error))
            return None
        waiting = False
        for volume in volumes:
            volume_id = str(volume["VolumeId"])
            instance = wanted[volume_id]
            if any(str(a["InstanceId"]) == instance.provider_id for a in volume.get("Attachments") or []):
                continue
            if instance.state is not MachineState.RUNNING or volume["State"] != "available":
                # Pending, or the last instance still lets go of the volume.
                waiting = True
                continue
            try:
                await self.call(
                    "AttachVolume",
                    {"VolumeId": volume_id, "InstanceId": instance.provider_id, "Device": STORE_VOLUME_DEVICE},
                )
            except ApiError as error:
                if error.code not in {"IncorrectState", "VolumeInUse", "IncorrectInstanceState"}:
                    raise
                log.info("store_volume_attach_later", volume=volume_id, instance=instance.provider_id, code=error.code)
                waiting = True
                continue
            log.info("store_volume_attached", volume=volume_id, instance=instance.provider_id)
        return ATTACH_POLL_SECONDS if waiting else None

    async def terminate(self, provider_id: str) -> None:
        try:
            await self.call("TerminateInstances", {"InstanceIds": [provider_id]})
        except ApiError as error:
            # An instance EC2 no longer knows costs nothing.
            if error.code not in {"InvalidInstanceID.NotFound", "InvalidInstanceID.Malformed"}:
                raise

    async def machines(self, tags: Mapping[str, str]) -> list[Machine]:
        instances = await self._paged(
            "DescribeInstances",
            {"Filters": tag_filters(tags)},
            lambda page: [one for reservation in page["Reservations"] for one in reservation["Instances"]],
        )
        spot_ids = [str(one["SpotInstanceRequestId"]) for one in instances if one.get("SpotInstanceRequestId")]
        notices = await self._notices(spot_ids)
        return [machine(one, notices.get(str(one.get("SpotInstanceRequestId")))) for one in instances]

    async def _notices(self, request_ids: Sequence[str]) -> dict[str, float]:
        if not request_ids:
            return {}
        requests = await self._paged(
            "DescribeSpotInstanceRequests",
            {"SpotInstanceRequestIds": list(request_ids)},
            lambda page: list(page["SpotInstanceRequests"]),
        )
        notices = {}
        for request in requests:
            notice = notice_of(request)
            if notice is not None:
                notices[str(request["SpotInstanceRequestId"])] = notice
        return notices

    async def _paged(self, operation: str, params: Wire, items: Any) -> list[Wire]:  # noqa: ANN401 -- a page -> its items
        found: list[Wire] = []
        token: str | None = None
        while True:
            page = await self.call(operation, {**params, **({"NextToken": token} if token else {})})
            found.extend(items(page))
            token = page.get("NextToken")
            if not token:
                return found

    async def close(self) -> None:
        await self._http.close()
