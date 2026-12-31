"""The EC2 provider against a stand-in endpoint: botocore's serializer, signer and parser on real calls. nixidae/nixidae#1198.

The stand-in answers in EC2's own XML, so the parse is the one a live call takes.
"""

from __future__ import annotations

import ast
import base64
import datetime
import json
import subprocess
import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import aiohttp
import anyio
import pytest
from aiohttp import web
from botocore.session import Session
from botocore.validate import ParamValidator

from pynixd.config import (
    Ec2Settings,
    Ec2StoreVolumeSettings,
    Ec2TemplateSettings,
    ProvisioningPoolSettings,
    ProvisioningSettings,
)
from pynixd.provisioning.ec2 import (
    ATTACH_POLL_SECONDS,
    CLOSE_METADATA,
    INSTANCE_STORE,
    NEW_VOLUME,
    STORE_VOLUME_ID_TAG,
    STORE_VOLUME_TAG,
    Ec2Provider,
    Place,
    bootstrap,
    client_token,
    machine,
    newest_prices,
    notice_of,
    on_own_disk,
    places,
    run_params,
    store_device,
)
from pynixd.provisioning.provider import Machine, MachineState, NoCapacity, ProviderError, StillHeld

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

NS = 'xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"'
TICKET = json.dumps({"token": "secret-token", "system_features": ["big-parallel"], "max_jobs": 4})


def _error(code: str, message: str = "m") -> web.Response:
    body = f"<Response><Errors><Error><Code>{code}</Code><Message>{message}</Message></Error></Errors><RequestID>x</RequestID></Response>"
    return web.Response(status=500 if code.startswith("Insufficient") else 400, text=body, content_type="text/xml")


def _instance(instance_id: str, state: str, spot: str | None = None) -> str:
    spot_xml = "" if spot is None else f"<spotInstanceRequestId>{spot}</spotInstanceRequestId>"
    return (
        f"<item><instanceId>{instance_id}</instanceId><instanceState><code>0</code><name>{state}</name></instanceState>"
        f"{spot_xml}<tagSet><item><key>pynixd-owner</key><value>me</value></item></tagSet></item>"
    )


@dataclass
class _Volume:
    volume_id: str
    zone: str
    tags: dict[str, str]
    state: str = "available"
    attached_to: str | None = None

    def xml(self) -> str:
        attachments = (
            ""
            if self.attached_to is None
            else f"<item><volumeId>{self.volume_id}</volumeId><instanceId>{self.attached_to}</instanceId>"
            "<device>/dev/sdf</device><status>attached</status></item>"
        )
        tags = "".join(f"<item><key>{k}</key><value>{v}</value></item>" for k, v in self.tags.items())
        return (
            f"<item><volumeId>{self.volume_id}</volumeId><availabilityZone>{self.zone}</availabilityZone>"
            f"<status>{self.state}</status><attachmentSet>{attachments}</attachmentSet><tagSet>{tags}</tagSet></item>"
        )


class FakeEc2:
    def __init__(self) -> None:
        self.calls: list[dict[str, str]] = []
        self.run_errors: list[str] = []
        self.signed: list[bool] = []
        self.volumes: list[_Volume] = []
        self.disks: dict[str, int] | None = {}
        """By instance type, the GB of its own disks; None: the caller may not ask."""
        self.prices: dict[tuple[str, str], float] | None = {}
        """By instance type and zone letter, the spot price; None: the caller may not ask."""
        self.price_pages = 1
        self.broken_page: int | None = None
        self.no_subnet_in: set[str] = set()
        """Zones that the default VPC does not reach."""
        self.hang: set[str] = set()
        """Actions that never answer."""

    def _instance_types(self, params: dict[str, str]) -> web.Response:
        if self.disks is None:
            return _error("UnauthorizedOperation")
        asked = {value for key, value in params.items() if key.startswith("Filter.1.Value.")}
        items = ""
        for name in sorted(asked & self.disks.keys()):
            size = self.disks[name]
            storage = (
                f"<instanceStorageInfo><disks><item><count>6</count><sizeInGB>{size}</sizeInGB></item></disks></instanceStorageInfo>"
                if size
                else ""
            )
            items += f"<item><instanceType>{name}</instanceType>{storage}</item>"
        return web.Response(
            text=f"<DescribeInstanceTypesResponse {NS}><instanceTypeSet>{items}</instanceTypeSet></DescribeInstanceTypesResponse>",
            content_type="text/xml",
        )

    def _spot_prices(self, params: dict[str, str]) -> web.Response:
        if self.prices is None:
            return _error("UnauthorizedOperation")
        page = int(params.get("NextToken", "0"))
        if page == self.broken_page:
            return _error("InternalError")
        asked = {value for key, value in params.items() if key.startswith("InstanceType.")}
        rows = [(*at, price) for at, price in self.prices.items() if at[0] in asked]
        items = "".join(
            f"<item><instanceType>{name}</instanceType><productDescription>Linux/UNIX</productDescription>"
            f"<spotPrice>{price}</spotPrice><timestamp>2026-12-31T10:00:00.000Z</timestamp>"
            f"<availabilityZone>eu-north-1{zone}</availabilityZone></item>"
            for name, zone, price in rows[page :: self.price_pages]
        )
        following = f"<nextToken>{page + 1}</nextToken>" if page + 1 < self.price_pages else "<nextToken/>"
        return web.Response(
            text=f"<DescribeSpotPriceHistoryResponse {NS}><spotPriceHistorySet>{items}</spotPriceHistorySet>{following}"
            "</DescribeSpotPriceHistoryResponse>",
            content_type="text/xml",
        )

    def runs(self) -> list[dict[str, str]]:
        return [call for call in self.calls if call["Action"] == "RunInstances"]

    def tried(self) -> list[tuple[str, str]]:
        """The type and the zone letter of each launch call."""
        return [
            (call["InstanceType"], call.get("Placement.AvailabilityZone", "").removeprefix("eu-north-1"))
            for call in self.runs()
        ]

    def actions(self) -> list[str]:
        return [call["Action"] for call in self.calls]

    def _volumes(self, params: dict[str, str]) -> web.Response:
        found = self.volumes
        if "VolumeId.1" in params:
            ids = {value for key, value in params.items() if key.startswith("VolumeId.")}
            found = [one for one in found if one.volume_id in ids]
            if not found:
                return _error("InvalidVolume.NotFound")
        if params.get("Filter.1.Name", "").startswith("tag:"):
            key = params["Filter.1.Name"].removeprefix("tag:")
            found = [one for one in found if one.tags.get(key) == params["Filter.1.Value.1"]]
        items = "".join(one.xml() for one in found)
        return web.Response(
            text=f"<DescribeVolumesResponse {NS}><volumeSet>{items}</volumeSet></DescribeVolumesResponse>",
            content_type="text/xml",
        )

    def _create_volume(self, params: dict[str, str]) -> web.Response:
        tags = {
            params[key]: params[key.removesuffix("Key") + "Value"]
            for key in params
            if key.startswith("TagSpecification.1.Tag.") and key.endswith(".Key")
        }
        volume = _Volume(f"vol-{len(self.volumes) + 1}", params["AvailabilityZone"], tags, state="creating")
        self.volumes.append(volume)
        body = (
            f"<CreateVolumeResponse {NS}><volumeId>{volume.volume_id}</volumeId>"
            f"<availabilityZone>{volume.zone}</availabilityZone><status>creating</status></CreateVolumeResponse>"
        )
        return web.Response(text=body, content_type="text/xml")

    def _attach(self, params: dict[str, str]) -> web.Response:
        [volume] = [one for one in self.volumes if one.volume_id == params["VolumeId"]]
        if volume.state != "available":
            return _error("VolumeInUse")
        volume.state, volume.attached_to = "in-use", params["InstanceId"]
        body = (
            f"<AttachVolumeResponse {NS}><volumeId>{volume.volume_id}</volumeId>"
            f"<instanceId>{volume.attached_to}</instanceId><device>/dev/sdf</device><status>attaching</status>"
            "</AttachVolumeResponse>"
        )
        return web.Response(text=body, content_type="text/xml")

    async def handle(self, request: web.Request) -> web.Response:
        form = dict(await request.post())
        params = {key: str(value) for key, value in form.items()}
        self.calls.append(params)
        self.signed.append(request.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256"))
        action = params["Action"]
        if action in self.hang:
            await anyio.sleep_forever()
        if action == "DescribeSpotPriceHistory":
            return self._spot_prices(params)
        if action == "DescribeInstanceTypes":
            return self._instance_types(params)
        if action == "DescribeVolumes":
            return self._volumes(params)
        if action == "CreateVolume":
            return self._create_volume(params)
        if action == "AttachVolume":
            return self._attach(params)
        if action == "DescribeAvailabilityZones":
            zones = "".join(
                f"<item><zoneName>{z}</zoneName><zoneState>available</zoneState></item>"
                for z in ("eu-north-1c", "eu-north-1a", "eu-north-1b")
            )
            return web.Response(
                text=f"<DescribeAvailabilityZonesResponse {NS}><availabilityZoneInfo>{zones}</availabilityZoneInfo>"
                "</DescribeAvailabilityZonesResponse>",
                content_type="text/xml",
            )
        if action == "RunInstances":
            if (zone := params.get("Placement.AvailabilityZone")) in self.no_subnet_in:
                return _error("InvalidInput", f"No default subnet for availability zone: '{zone}'.")
            if self.run_errors:
                return _error(self.run_errors.pop(0))
            body = f"<RunInstancesResponse {NS}><reservationId>r</reservationId><instancesSet>{_instance('i-new', 'pending')}</instancesSet></RunInstancesResponse>"
        elif action == "DescribeInstances":
            items = _instance("i-1", "running", "sir-1") + _instance("i-2", "terminated")
            body = f"<DescribeInstancesResponse {NS}><reservationSet><item><reservationId>r</reservationId><instancesSet>{items}</instancesSet></item></reservationSet></DescribeInstancesResponse>"
        elif action == "DescribeSpotInstanceRequests":
            body = (
                f"<DescribeSpotInstanceRequestsResponse {NS}><spotInstanceRequestSet><item>"
                "<spotInstanceRequestId>sir-1</spotInstanceRequestId>"
                "<status><code>marked-for-termination</code><updateTime>2026-11-17T10:00:00.000Z</updateTime></status>"
                "</item></spotInstanceRequestSet></DescribeSpotInstanceRequestsResponse>"
            )
        elif action == "TerminateInstances":
            return _error("InvalidInstanceID.NotFound")
        else:
            return _error("InvalidAction")
        return web.Response(text=body, content_type="text/xml")


@pytest.fixture
async def ec2(monkeypatch: pytest.MonkeyPatch, tmp_path: object) -> AsyncIterator[tuple[FakeEc2, Ec2Provider]]:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI")
    monkeypatch.setenv("AWS_CONFIG_FILE", "/nonexistent")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
    fake = FakeEc2()
    app = web.Application()
    app.router.add_post("/", fake.handle)
    # A call that hangs must not hold the end of its test.
    runner = web.AppRunner(app, shutdown_timeout=0.1)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    settings = Ec2Settings(
        region="eu-north-1",
        endpoint=f"http://127.0.0.1:{port}/",
        templates={
            "small": Ec2TemplateSettings(instance_types=["c7i.xlarge", "m7a.xlarge"]),
            "big": Ec2TemplateSettings(
                instance_types=["c8g.metal-48xl"],
                arch="aarch64",
                store_volume=Ec2StoreVolumeSettings(size_gib=300, iops=6000, throughput=500),
            ),
            "new": Ec2TemplateSettings(
                instance_types=["c8g.metal-48xl", "c7g.metal"],
                arch="aarch64",
                store_volume=Ec2StoreVolumeSettings(size_gib=300, iops=6000, throughput=500, keep=False),
            ),
            "either": Ec2TemplateSettings(
                instance_types=["c8gd.48xlarge", "c8g.48xlarge"],
                arch="aarch64",
                instance_store=True,
                store_volume=Ec2StoreVolumeSettings(size_gib=300, iops=6000, throughput=500, keep=False),
            ),
        },
    )
    provider = Ec2Provider(settings)
    try:
        yield fake, provider
    finally:
        await provider.close()
        await runner.cleanup()


async def test_a_launch_is_a_tagged_spot_instance_that_terminates_on_shutdown(
    ec2: tuple[FakeEc2, Ec2Provider],
) -> None:
    fake, provider = ec2
    machine = await provider.launch("small", {"pynixd-owner": "me", "pynixd-instance": "small-1"}, TICKET)
    assert machine.provider_id == "i-new"
    assert machine.state is MachineState.PENDING
    assert machine.end_notice == "ec2"
    assert machine.free_when_interrupted
    [call] = fake.runs()
    assert all(fake.signed)
    assert call["InstanceType"] == "c7i.xlarge"
    assert call["InstanceInitiatedShutdownBehavior"] == "terminate"
    assert call["InstanceMarketOptions.MarketType"] == "spot"
    kinds = {value for key, value in call.items() if key.endswith(".ResourceType")}
    assert kinds == {"instance", "volume", "network-interface", "spot-instances-request"}
    for n in range(1, 5):
        tags = {
            call[f"TagSpecification.{n}.Tag.{m}.Key"]: call[f"TagSpecification.{n}.Tag.{m}.Value"] for m in (1, 2, 3)
        }
        assert tags == {"pynixd-cloud-builder": "true", "pynixd-instance": "small-1", "pynixd-owner": "me"}
    script = base64.b64decode(call["UserData"]).decode()
    assert TICKET in script


async def test_a_type_with_no_capacity_gives_way_to_the_next(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.run_errors = ["InsufficientInstanceCapacity"]
    await provider.launch("small", {"pynixd-instance": "small-2"}, TICKET)
    first, second = fake.runs()
    assert [first["InstanceType"], second["InstanceType"]] == ["c7i.xlarge", "m7a.xlarge"]
    assert first["ClientToken"] != second["ClientToken"]


async def test_no_type_with_capacity_is_no_capacity(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.run_errors = ["InsufficientInstanceCapacity", "MaxSpotInstanceCountExceeded"]
    with pytest.raises(NoCapacity, match="MaxSpotInstanceCountExceeded"):
        await provider.launch("small", {"pynixd-instance": "small-3"}, TICKET)


async def test_another_launch_error_is_a_provider_error_and_tries_no_other_type(
    ec2: tuple[FakeEc2, Ec2Provider],
) -> None:
    fake, provider = ec2
    fake.run_errors = ["UnauthorizedOperation"]
    with pytest.raises(ProviderError, match="UnauthorizedOperation"):
        await provider.launch("small", {"pynixd-instance": "small-4"}, TICKET)
    assert len(fake.runs()) == 1


async def test_machines_filter_by_tag_and_carry_the_spot_notice(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    machines = {one.provider_id: one for one in await provider.machines({"pynixd-owner": "me"})}
    assert fake.calls[0]["Filter.1.Name"] == "tag:pynixd-owner"
    assert fake.calls[0]["Filter.1.Value.1"] == "me"
    assert machines["i-1"].state is MachineState.RUNNING
    assert machines["i-1"].tags == {"pynixd-owner": "me"}
    ends = datetime.datetime(2026, 11, 17, 10, 2, tzinfo=datetime.UTC).timestamp()
    assert machines["i-1"].notice == ends
    assert machines["i-2"].state is MachineState.ENDED
    assert machines["i-2"].notice is None


BIG_TAGS = {"pynixd-owner": "me", "pynixd-instance": "big-1"}


async def test_a_first_launch_makes_the_store_volume_and_starts_in_its_zone(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2

    machine = await provider.launch("big", BIG_TAGS, TICKET)

    assert machine.end_notice is None, "it powers off at the notice, and does nothing else"
    [volume] = fake.volumes
    assert volume.zone == "eu-north-1a", "the region's first zone, sorted"
    assert volume.tags == {"pynixd-cloud-builder": "true", STORE_VOLUME_TAG: "me/big"}
    create = next(call for call in fake.calls if call["Action"] == "CreateVolume")
    assert (create["VolumeType"], create["Size"], create["Iops"], create["Throughput"]) == ("gp3", "300", "6000", "500")
    run = next(call for call in fake.calls if call["Action"] == "RunInstances")
    assert run["Placement.AvailabilityZone"] == "eu-north-1a"
    instance_tags = {
        run[key]: run[key.removesuffix("Key") + "Value"]
        for key in run
        if key.startswith("TagSpecification.1.Tag.") and key.endswith(".Key")
    }
    assert instance_tags[STORE_VOLUME_ID_TAG] == volume.volume_id
    assert store_device(volume.volume_id) in base64.b64decode(run["UserData"]).decode()


async def test_a_later_launch_reuses_the_volume_and_its_zone(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.volumes.append(_Volume("vol-old", "eu-north-1c", {STORE_VOLUME_TAG: "me/big"}))

    await provider.launch("big", BIG_TAGS, TICKET)

    assert "CreateVolume" not in fake.actions()
    run = next(call for call in fake.calls if call["Action"] == "RunInstances")
    assert run["Placement.AvailabilityZone"] == "eu-north-1c"
    assert store_device("vol-old") in base64.b64decode(run["UserData"]).decode()


async def test_no_machine_starts_while_another_one_holds_the_volume(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    """It would wait for the volume past its bootstrap deadline, power off, and hold the volume from the next one: a
    loop of machines that never build, nixidae/nixidae#2414. No fresh store in another zone either."""
    fake, provider = ec2
    fake.volumes.append(
        _Volume("vol-old", "eu-north-1c", {STORE_VOLUME_TAG: "me/big"}, state="in-use", attached_to="i-old")
    )

    with pytest.raises(StillHeld, match=r"vol-old.*i-old"):
        await provider.launch("big", BIG_TAGS, TICKET)
    assert "RunInstances" not in fake.actions()
    assert "CreateVolume" not in fake.actions()

    fake.volumes[0].state, fake.volumes[0].attached_to = "available", None
    await provider.launch("big", BIG_TAGS, TICKET)
    assert fake.actions().count("RunInstances") == 1


async def test_another_owners_volume_is_not_taken(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.volumes.append(_Volume("vol-theirs", "eu-north-1c", {STORE_VOLUME_TAG: "them/big"}))

    await provider.launch("big", BIG_TAGS, TICKET)

    assert len(fake.volumes) == 2, "a volume of its own"


async def test_no_capacity_in_the_volumes_zone_launches_a_fresh_store(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.volumes.append(_Volume("vol-old", "eu-north-1c", {STORE_VOLUME_TAG: "me/big"}))
    fake.run_errors = ["InsufficientInstanceCapacity"]

    machine = await provider.launch("big", BIG_TAGS, TICKET)

    assert machine.end_notice == "ec2"
    first, second = [call for call in fake.calls if call["Action"] == "RunInstances"]
    assert first["Placement.AvailabilityZone"] == "eu-north-1c"
    assert "Placement.AvailabilityZone" not in second
    assert STORE_VOLUME_ID_TAG not in second.values()
    assert "nvme-Amazon_Elastic_Block_Store" not in base64.b64decode(second["UserData"]).decode()
    assert first["ClientToken"] != second["ClientToken"]


def _wanting(state: MachineState, volume_id: str = "vol-old") -> Machine:
    return Machine("i-1", state, {**BIG_TAGS, STORE_VOLUME_ID_TAG: volume_id})


async def test_a_running_instance_gets_its_free_volume(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.volumes.append(_Volume("vol-old", "eu-north-1c", {STORE_VOLUME_TAG: "me/big"}))

    assert await provider.converge([_wanting(MachineState.RUNNING)]) is None

    assert fake.volumes[0].attached_to == "i-1"
    attach = next(call for call in fake.calls if call["Action"] == "AttachVolume")
    assert (attach["VolumeId"], attach["InstanceId"], attach["Device"]) == ("vol-old", "i-1", "/dev/sdf")
    assert await provider.converge([_wanting(MachineState.RUNNING)]) is None
    assert fake.actions().count("AttachVolume") == 1, "attached once"


@pytest.mark.parametrize(
    ("state", "volume_state"),
    [
        pytest.param(MachineState.PENDING, "available", id="instance-pending"),
        pytest.param(MachineState.RUNNING, "in-use", id="last-instance-still-holds-it"),
    ],
)
async def test_an_attach_that_cannot_happen_yet_asks_again_soon(
    ec2: tuple[FakeEc2, Ec2Provider], state: MachineState, volume_state: str
) -> None:
    fake, provider = ec2
    held = None if volume_state == "available" else "i-old"
    fake.volumes.append(_Volume("vol-old", "eu-north-1c", {}, state=volume_state, attached_to=held))

    assert await provider.converge([_wanting(state)]) == ATTACH_POLL_SECONDS

    assert "AttachVolume" not in fake.actions()


async def test_converge_ignores_machines_without_a_volume(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    assert await provider.converge([Machine("i-1", MachineState.RUNNING, dict(BIG_TAGS))]) is None
    assert fake.calls == []


async def test_a_deleted_volume_is_logged_not_raised(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    _, provider = ec2
    assert await provider.converge([_wanting(MachineState.RUNNING, "vol-gone")]) is None


def _settings(*pools: ProvisioningPoolSettings, keep: bool = True) -> ProvisioningSettings:
    return ProvisioningSettings(
        provider="ec2",
        ec2=Ec2Settings(
            region="eu-north-1",
            templates={
                "big": Ec2TemplateSettings(
                    instance_types=["c8g.metal-48xl"], store_volume=Ec2StoreVolumeSettings(size_gib=300, keep=keep)
                )
            },
        ),
        pools=list(pools),
    )


def _instance_disks(call: dict[str, str]) -> dict[str, dict[str, str]]:
    """The block devices of a RunInstances call, by device name."""
    disks: dict[str, dict[str, str]] = {}
    for key, name in call.items():
        if key.startswith("BlockDeviceMapping.") and key.endswith(".DeviceName"):
            prefix = key.removesuffix("DeviceName") + "Ebs."
            disks[name] = {k.removeprefix(prefix): v for k, v in call.items() if k.startswith(prefix)}
    return disks


async def test_a_volume_that_is_not_kept_comes_and_goes_with_its_instance(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    await provider.launch("new", {"pynixd-owner": "me", "pynixd-instance": "new-1"}, TICKET)
    assert not any("Volume" in action for action in fake.actions()), "no volume is looked for, made or attached"
    [call] = fake.runs()
    assert _instance_disks(call)["/dev/sdf"] == {
        "VolumeSize": "300",
        "VolumeType": "gp3",
        "Iops": "6000",
        "Throughput": "500",
        "DeleteOnTermination": "true",
    }
    assert not any(key.startswith("Placement") for key in call), "any zone"
    assert STORE_VOLUME_TAG not in call.values()
    assert STORE_VOLUME_ID_TAG not in call.values()
    script = base64.b64decode(call["UserData"]).decode()
    assert f"STORE_DEVICE = {NEW_VOLUME!r}" in script
    assert "STORE_FLAGS = []" in script, "no collection, and no power-off at the notice"


def _place(call: dict[str, str]) -> str:
    """Where a RunInstances call puts the store; its disks and its user data must agree."""
    script = base64.b64decode(call["UserData"]).decode()
    own = f"STORE_DEVICE = {INSTANCE_STORE!r}" in script
    assert own != (f"STORE_DEVICE = {NEW_VOLUME!r}" in script)
    assert own != ("/dev/sdf" in _instance_disks(call))
    assert own != ("NEW_VOLUME = True" in script)
    assert "STORE_ENDS = True" in script
    return "disk" if own else "volume"


def _launches(fake: FakeEc2) -> list[tuple[str, str]]:
    return [(call["InstanceType"], _place(call)) for call in fake.calls if call["Action"] == "RunInstances"]


async def test_each_type_gets_the_place_that_it_has(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.disks = {"c8gd.48xlarge": 1900, "c8g.48xlarge": 0}
    fake.run_errors = ["InsufficientInstanceCapacity"]
    await provider.launch("either", {"pynixd-instance": "either-1"}, TICKET)
    await provider.launch("either", {"pynixd-instance": "either-2"}, TICKET)
    assert _launches(fake) == [("c8gd.48xlarge", "disk"), ("c8g.48xlarge", "volume"), ("c8gd.48xlarge", "disk")]
    assert fake.actions().count("DescribeInstanceTypes") == 1, "what a type has does not change"


@pytest.mark.parametrize("disks", [None, {"c8g.48xlarge": 0}])
async def test_a_type_that_ec2_does_not_describe_gets_the_volume(
    ec2: tuple[FakeEc2, Ec2Provider], disks: dict[str, int] | None
) -> None:
    fake, provider = ec2
    fake.disks = disks
    await provider.launch("either", {"pynixd-instance": "either-1"}, TICKET)
    fake.disks = {"c8gd.48xlarge": 1900, "c8g.48xlarge": 0}
    await provider.launch("either", {"pynixd-instance": "either-2"}, TICKET)
    assert _launches(fake) == [("c8gd.48xlarge", "volume"), ("c8gd.48xlarge", "disk")], "the next launch asks again"


async def test_no_room_for_a_volume_gives_way_to_a_type_with_a_disk(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.disks = {"c8gd.48xlarge": 0, "c8g.48xlarge": 1900}
    fake.run_errors = ["VolumeLimitExceeded"]
    await provider.launch("either", {"pynixd-instance": "either-1"}, TICKET)
    assert _launches(fake) == [("c8gd.48xlarge", "volume"), ("c8g.48xlarge", "disk")]


@pytest.mark.parametrize("template", ["small", "new"])
async def test_a_template_with_one_place_asks_for_no_disks(ec2: tuple[FakeEc2, Ec2Provider], template: str) -> None:
    fake, provider = ec2
    await provider.launch(template, {"pynixd-instance": "one-1"}, TICKET)
    assert "DescribeInstanceTypes" not in fake.actions()


DEAR_AND_CHEAP = {
    ("c7i.xlarge", "a"): 3.03,
    ("c7i.xlarge", "b"): 1.02,
    ("m7a.xlarge", "a"): 1.21,
    ("m7a.xlarge", "c"): 2.49,
}
IN_ROUNDS = [("c7i.xlarge", "b"), ("m7a.xlarge", "a"), ("c7i.xlarge", "a"), ("m7a.xlarge", "c")]
NONE_FREE = "InsufficientInstanceCapacity"


def test_places_go_in_rounds() -> None:
    prices = {"x": {"a": 3.0, "b": 1.0, "c": 1.0}, "z": {"a": 2.0}}
    assert [(one.instance_type, one.zone) for one in places(["x", "y", "z"], prices)] == [
        ("x", "b"),
        ("y", None),
        ("z", "a"),
        ("x", "c"),
        ("x", "a"),
    ]
    assert places(["x", "y"], {}) == [Place("x"), Place("y")]


def test_the_newest_price_of_a_zone_wins() -> None:
    def row(price: str, hour: int) -> dict[str, object]:
        at = datetime.datetime(2026, 12, 31, hour, tzinfo=datetime.UTC)
        return {"InstanceType": "x", "AvailabilityZone": "a", "SpotPrice": price, "Timestamp": at}

    assert newest_prices(["x", "y"], [row("2.5", 9), row("1.5", 10), row("3.5", 8)]) == {"x": {"a": 1.5}, "y": {}}


@pytest.mark.parametrize("pages", [1, 3])
async def test_a_launch_tries_the_cheap_zone_of_each_type_first(ec2: tuple[FakeEc2, Ec2Provider], pages: int) -> None:
    fake, provider = ec2
    fake.prices, fake.price_pages = DEAR_AND_CHEAP, pages
    fake.run_errors = [NONE_FREE] * 3
    await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert fake.tried() == IN_ROUNDS
    assert len({call["ClientToken"] for call in fake.runs()}) == 4
    await provider.launch("small", {"pynixd-instance": "small-2"}, TICKET)
    assert fake.tried()[4:] == IN_ROUNDS[:1]
    assert fake.actions().count("DescribeSpotPriceHistory") == pages, "the second launch has the prices"


@pytest.mark.parametrize("missing", ["right", "answer", "page"])
async def test_without_prices_ec2_picks_the_zone(
    ec2: tuple[FakeEc2, Ec2Provider], missing: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake, provider = ec2
    fake.prices, fake.price_pages = DEAR_AND_CHEAP, 2
    if missing == "right":
        fake.prices = None
    elif missing == "answer":
        monkeypatch.setattr("pynixd.provisioning.ec2.PRICES_WAIT_SECONDS", 0.05)
        fake.hang = {"DescribeSpotPriceHistory"}
    else:
        fake.broken_page = 1
    fake.run_errors = [NONE_FREE]
    await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert fake.tried() == [("c7i.xlarge", ""), ("m7a.xlarge", "")]
    fake.prices, fake.hang, fake.broken_page = DEAR_AND_CHEAP, set(), None
    # A loaded host takes longer than the first wait for an answer that comes.
    monkeypatch.setattr("pynixd.provisioning.ec2.PRICES_WAIT_SECONDS", 30)
    await provider.launch("small", {"pynixd-instance": "small-2"}, TICKET)
    assert fake.tried()[2:] == IN_ROUNDS[:1], "the next launch asks again"


async def test_a_zone_without_a_subnet_gives_way(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.prices = DEAR_AND_CHEAP
    fake.no_subnet_in = {"eu-north-1b"}
    await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert fake.tried() == IN_ROUNDS[:2]


async def test_no_zone_with_a_subnet_leaves_the_zone_to_ec2(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.prices = DEAR_AND_CHEAP
    fake.no_subnet_in = {f"eu-north-1{letter}" for letter in "abc"}
    await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert fake.tried() == [*IN_ROUNDS, ("c7i.xlarge", "")]


async def test_a_limit_of_the_account_skips_the_types_other_zones(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.prices = DEAR_AND_CHEAP
    fake.run_errors = ["VcpuLimitExceeded", NONE_FREE]
    await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert fake.tried() == [IN_ROUNDS[0], IN_ROUNDS[1], IN_ROUNDS[3]]


async def test_no_room_for_a_volume_skips_each_place_that_needs_one(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.prices = {(name, zone): 1.0 for name in ("c8gd.48xlarge", "c8g.48xlarge") for zone in "ab"}
    fake.disks = {"c8gd.48xlarge": 0, "c8g.48xlarge": 1900}
    fake.run_errors = ["VolumeLimitExceeded", "InsufficientVolumeCapacity"]
    await provider.launch("either", {"pynixd-instance": "either-1"}, TICKET)
    assert fake.tried() == [("c8gd.48xlarge", "a"), ("c8g.48xlarge", "a"), ("c8g.48xlarge", "b")]


async def test_a_template_that_no_zone_can_launch_is_an_error(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    """The prices name only zones that offer the type, so the settings are wrong and no wait helps."""
    fake, provider = ec2
    fake.prices = DEAR_AND_CHEAP
    fake.run_errors = ["Unsupported"] * 4
    with pytest.raises(ProviderError, match="no zone can launch this template") as raised:
        await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert not isinstance(raised.value, NoCapacity)
    fake.run_errors = ["Unsupported"] * 3 + [NONE_FREE]
    with pytest.raises(NoCapacity):
        await provider.launch("small", {"pynixd-instance": "small-2"}, TICKET)


@pytest.mark.parametrize("failure", ["InternalError", "silence"])
async def test_a_launch_call_that_may_have_started_a_machine_is_the_last(
    ec2: tuple[FakeEc2, Ec2Provider], failure: str
) -> None:
    fake, provider = ec2
    fake.prices = DEAR_AND_CHEAP
    if failure == "silence":
        provider._http._timeout = aiohttp.ClientTimeout(total=0.3)
        fake.hang = {"RunInstances"}
    else:
        fake.run_errors = [failure]
    with pytest.raises(ProviderError) as raised:
        await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert not isinstance(raised.value, NoCapacity)
    assert fake.tried() == IN_ROUNDS[:1]


async def test_a_launch_begins_no_call_when_its_time_is_over(
    ec2: tuple[FakeEc2, Ec2Provider], monkeypatch: pytest.MonkeyPatch
) -> None:
    fake, provider = ec2
    fake.prices = DEAR_AND_CHEAP
    fake.run_errors = [NONE_FREE] * 4
    monkeypatch.setattr("pynixd.provisioning.ec2.TRY_SECONDS", 0.0)
    with pytest.raises(NoCapacity):
        await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert fake.tried() == IN_ROUNDS[:1], "one call always"


async def test_a_kept_volume_decides_the_zone_until_the_launch_goes_on_without_it(
    ec2: tuple[FakeEc2, Ec2Provider],
) -> None:
    fake, provider = ec2
    fake.prices = {("c8g.metal-48xl", "a"): 3.0, ("c8g.metal-48xl", "b"): 1.0}
    tags = {"pynixd-owner": "me", "pynixd-instance": "big-1"}
    await provider.launch("big", tags, TICKET)
    assert fake.tried() == [("c8g.metal-48xl", "a")]
    assert "DescribeSpotPriceHistory" not in fake.actions()
    fake.volumes[0].state = "available"
    fake.run_errors = ["Unsupported"]
    await provider.launch("big", {**tags, "pynixd-instance": "big-2"}, TICKET)
    assert fake.tried()[1:] == [("c8g.metal-48xl", "a"), ("c8g.metal-48xl", "b")]


async def test_a_subnet_decides_the_zone(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    fake, provider = ec2
    fake.prices = DEAR_AND_CHEAP
    provider._settings.templates["small"].subnet_id = "subnet-1"
    await provider.launch("small", {"pynixd-instance": "small-1"}, TICKET)
    assert fake.actions() == ["RunInstances"]
    assert fake.tried() == [("c7i.xlarge", "")]


def test_the_own_disk_must_hold_the_store() -> None:
    volume = Ec2StoreVolumeSettings(size_gib=300, keep=False)
    both = Ec2TemplateSettings(instance_types=["c8g.large"], instance_store=True, store_volume=volume)
    least = 300 * 2**30
    assert [on_own_disk(both, size) for size in (None, 0, least - 1, least)] == [False, False, False, True]
    assert on_own_disk(Ec2TemplateSettings(instance_types=["c8gd.large"], instance_store=True), None)
    assert not on_own_disk(Ec2TemplateSettings(instance_types=["c8gd.large"], store_volume=volume), least)


@pytest.mark.parametrize(
    ("size_gib", "iops", "throughput", "wrong"),
    [(16, 8000, 2000, None), (16, 8001, 125, "iops"), (300, 3000, 750, None), (300, 3000, 751, "throughput")],
)
def test_a_volume_stays_within_the_limits_of_gp3(size_gib: int, iops: int, throughput: int, wrong: str | None) -> None:
    if wrong is None:
        Ec2StoreVolumeSettings(size_gib=size_gib, iops=iops, throughput=throughput)
        return
    with pytest.raises(ValueError, match=f"{wrong}: gp3 allows"):
        Ec2StoreVolumeSettings(size_gib=size_gib, iops=iops, throughput=throughput)


def test_a_volume_that_is_not_kept_takes_no_collection_settings() -> None:
    with pytest.raises(ValueError, match="takes no gc_max_age"):
        Ec2StoreVolumeSettings(size_gib=300, keep=False, gc_max_age=3600)


def _bootstrap_names(template: Ec2TemplateSettings) -> dict[str, Any]:
    """The constants and functions of a bootstrap, without the steps that it runs."""
    tree = ast.parse(bootstrap(TICKET, template))
    tree.body = [node for node in tree.body if not isinstance(node, ast.Try)]
    names: dict[str, Any] = {}
    exec(compile(tree, "bootstrap", "exec"), names)  # noqa: S102 -- pynixd's own script
    return names


NEW = Ec2TemplateSettings(instance_types=["c7i.xlarge"], store_volume=Ec2StoreVolumeSettings(size_gib=300, keep=False))


def _disks(tmp_path: Path, *names: str) -> str:
    """Names as udev makes them for one disk each; each points at a device file of its own."""
    for name in names:
        device = (
            tmp_path
            / f"dev-{name.partition('-')[0].partition('_')[0]}{name[name.find('-part') :] if '-part' in name else ''}"
        )
        device.touch()
        (tmp_path / name).symlink_to(device)
    return str(tmp_path / "vol*")


def test_the_new_volume_is_the_disk_with_nothing_on_it(tmp_path: Path) -> None:
    """Ubuntu's root disk has a partition with no file system, and udev gives each disk two names."""
    names = _bootstrap_names(NEW)
    pattern = _disks(tmp_path, "vol0", "vol0_1", "vol0-part1", "vol0-part14", "vol1", "vol1_1")
    in_use = {str(tmp_path / "dev-vol0"), str(tmp_path / "dev-vol0-part1")}
    names["is_empty"] = lambda device: device not in in_use
    assert names["store_disks"](pattern) == [str(tmp_path / "dev-vol1")]


def test_two_empty_disks_are_no_choice(tmp_path: Path) -> None:
    names = _bootstrap_names(NEW)
    names["is_empty"] = lambda _device: True
    with pytest.raises(RuntimeError, match="several empty disks"):
        names["mount_store"](_disks(tmp_path, "vol1", "vol2"))


def test_only_a_store_that_ends_with_its_machine_skips_the_flush_and_the_links() -> None:
    assert _bootstrap_names(NEW)["NEW_VOLUME"] is True
    kept = Ec2TemplateSettings(instance_types=["x"], store_volume=Ec2StoreVolumeSettings(size_gib=300))
    assert _bootstrap_names(kept)["NEW_VOLUME"] is False
    script = bootstrap(TICKET, kept)
    ends_at, plugins_at = (
        script.index("if STORE_ENDS:\n            # The store ends"),
        script.index("    # Only with plugins"),
    )
    for line in ("fsync-metadata = false", "auto-optimise-store = false"):
        assert ends_at < script.index(line) < plugins_at
    own = Ec2TemplateSettings(instance_types=["c8gd.metal-48xl"], instance_store=True)
    ends = [_bootstrap_names(template)["STORE_ENDS"] for template in (NEW, kept, own)]
    assert ends == [True, False, True]


def test_the_metadata_service_closes_before_anything_else_is_set_up() -> None:
    script = bootstrap(TICKET, Ec2TemplateSettings(instance_types=["c7i.xlarge"]))
    assert "169.254.169.254 meta skuid != 0 reject" in CLOSE_METADATA
    assert script.index("    close_metadata()\n") < script.index("    ticket = json.loads(TICKET)")


@pytest.mark.parametrize("error", [FileNotFoundError("nft"), subprocess.CalledProcessError(1, "nft")])
def test_a_machine_with_a_role_does_not_start_open(error: Exception, monkeypatch: pytest.MonkeyPatch) -> None:
    def fails(*_args: object, **_kwargs: object) -> None:
        raise error

    plain = _bootstrap_names(Ec2TemplateSettings(instance_types=["x"]))
    with_role = _bootstrap_names(Ec2TemplateSettings(instance_types=["x"], instance_profile="cache"))
    monkeypatch.setattr(subprocess, "run", fails)
    plain["close_metadata"]()
    with pytest.raises(type(error)):
        with_role["close_metadata"]()


def _pool(name: str, max_instances: int = 1) -> ProvisioningPoolSettings:
    return ProvisioningPoolSettings(name=name, template="big", systems=["aarch64-linux"], max_instances=max_instances)


def test_a_store_volume_serves_one_builder() -> None:
    _settings(_pool("one"))
    _settings(_pool("off", max_instances=0))
    with pytest.raises(ValueError, match="max_instances above 1"):
        _settings(_pool("two", max_instances=2))
    with pytest.raises(ValueError, match="pools"):
        _settings(_pool("a"), _pool("b"))


def test_a_volume_that_is_not_kept_serves_any_number_of_builders() -> None:
    settings = _settings(_pool("two", max_instances=2), _pool("b"), keep=False)
    assert len(settings.pools) == 2


async def test_terminating_an_unknown_instance_is_no_error(ec2: tuple[FakeEc2, Ec2Provider]) -> None:
    _, provider = ec2
    await provider.terminate("i-gone")


def test_a_stopped_instance_is_ended_and_still_billed() -> None:
    """Stopped keeps its root volume, and costs until it is terminated."""
    for state, billed in (("stopping", True), ("stopped", True), ("shutting-down", False), ("terminated", False)):
        found = machine({"InstanceId": "i-1", "State": {"Name": state}})
        assert (found.state, found.billed, found.gone) == (MachineState.ENDED, billed, not billed), state


def test_a_running_request_has_no_notice() -> None:
    assert notice_of({"Status": {"Code": "fulfilled"}}) is None


def test_the_client_token_is_one_per_launch_type_and_zone() -> None:
    tags = {"pynixd-instance": "a"}
    assert client_token(tags, "t1") == client_token(dict(tags), "t1")
    assert client_token(tags, "t1") != client_token(tags, "t2")
    assert client_token(tags, "t1") != client_token({"pynixd-instance": "b"}, "t1")
    assert len({client_token(tags, "t1", zone) for zone in (None, "a", "b")}) == 3
    assert len(client_token(tags, "t1")) <= 64


def test_the_bootstrap_is_python_that_never_prints_the_ticket() -> None:
    script = bootstrap(TICKET, Ec2TemplateSettings(instance_types=["c7i.xlarge"]))
    tree = ast.parse(script)
    assert script.startswith("#!/usr/bin/env python3\n")
    ticket_value = next(
        node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id == "TICKET"
        and isinstance(node.value, ast.Constant)
    )
    assert ticket_value == TICKET
    printed = [
        ast.unparse(node)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "print"
    ]
    assert printed
    assert not any("TICKET" in call or "ticket" in call for call in printed)
    assert "--idle-poweroff" in script
    assert '"--derivation-plugins", "/etc/pynixd/derivation-plugins.json"' in script


FAKE_SYSTEMD = """#!/bin/sh
echo "${0##*/} $*" >> "$CALLS"
case "$*" in *pynixd-bootstrap-deadline*) exit 1 ;; esac
"""
"""Records each call. The deadline's arming fails, so the script stops there: it never reaches `/etc` or the
download, even where the test runs as root."""


def test_the_bootstrap_arms_a_lifetime_first_and_powers_off_when_arming_fails(tmp_path: Path) -> None:
    """A builder outlives `max_lifetime` only with a hung kernel: no controller and no idle guard is needed."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("systemd-run", "systemctl"):
        (bin_dir / name).write_text(FAKE_SYSTEMD)
        (bin_dir / name).chmod(0o755)
    calls = tmp_path / "calls"
    script = tmp_path / "bootstrap.py"
    script.write_text(bootstrap(TICKET, Ec2TemplateSettings(instance_types=["c7g.xlarge"], max_lifetime=7200)))
    done = subprocess.run(
        [sys.executable, str(script)], env={"PATH": str(bin_dir), "CALLS": str(calls)}, capture_output=True, check=False
    )
    assert done.returncode != 0
    assert calls.read_text().splitlines() == [
        "systemd-run --unit=pynixd-max-lifetime --on-active=7200s systemctl poweroff",
        "systemd-run --unit=pynixd-bootstrap-deadline --on-active=180s systemctl poweroff",
        "systemctl poweroff",
    ]


def test_the_bootstrap_mounts_the_store_volume_before_the_installer_unpacks() -> None:
    script = bootstrap(TICKET, Ec2TemplateSettings(instance_types=["c7g.xlarge"]), "vol-0abc")
    ast.parse(script)
    assert "STORE_DEVICE = '/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_vol0abc'" in script
    assert script.index("mount_store(STORE_DEVICE)") < script.index('["tar", "-x", "-C", "/"]')
    assert "STORE_DEVICE = None" in bootstrap(TICKET, Ec2TemplateSettings(instance_types=["c7g.xlarge"]))


def test_the_bootstrap_compares_the_installer_before_it_unpacks_it() -> None:
    digest = "ab" * 32
    named = Ec2TemplateSettings(instance_types=["c7g.xlarge"], installer_url="https://e.org/i", installer_sha256=digest)
    script = bootstrap(TICKET, named)
    ast.parse(script)
    assert f"SHA256 = {digest!r}" in script
    assert script.index("raise InstallerMismatch") < script.index('["zstd", "-dc"]')
    assert "SHA256 = None" in bootstrap(TICKET, Ec2TemplateSettings(instance_types=["c7g.xlarge"]))


@pytest.mark.parametrize("digest", ["ab" * 31, "AB" * 32, "sha256:" + "ab" * 32, ""])
def test_an_installer_digest_is_64_hex_digits(digest: str) -> None:
    with pytest.raises(ValueError, match="installer_sha256"):
        Ec2TemplateSettings(instance_types=["x"], installer_url="https://e.org/i", installer_sha256=digest)


@pytest.mark.parametrize("template", [{"instance_types": ["x"]}, {"instance_types": ["x"], "installer_url": None}])
def test_the_default_installer_takes_no_digest(template: dict[str, object]) -> None:
    """Its content changes with each release, so a digest would soon refuse every machine."""
    with pytest.raises(ValueError, match="needs an installer_url"):
        Ec2TemplateSettings.model_validate({**template, "installer_sha256": "ab" * 32})


def test_the_instance_s_own_disk_holds_the_store() -> None:
    script = bootstrap(TICKET, Ec2TemplateSettings(instance_types=["c8id.2xlarge"], instance_store=True))
    ast.parse(script)
    assert f"STORE_DEVICE = {INSTANCE_STORE!r}" in script
    with pytest.raises(ValueError, match="both hold /nix"):
        Ec2TemplateSettings(
            instance_types=["c8id.2xlarge"], instance_store=True, store_volume=Ec2StoreVolumeSettings(size_gib=300)
        )


def test_nested_virtualization_is_asked_for_and_opened_to_the_build_users() -> None:
    plain = Ec2TemplateSettings(instance_types=["c8id.2xlarge"])
    nested = plain.model_copy(update={"nested_virtualization": True})
    asked = run_params(nested, "c8id.2xlarge", {}, "", "token")
    assert asked["CpuOptions"] == {"NestedVirtualization": "enabled"}
    # botocore refuses a parameter its model lacks, so an old botocore shows here and not at the first launch.
    shape = Session().get_service_model("ec2").operation_model("RunInstances").input_shape
    assert not ParamValidator().validate(asked, shape).has_errors()
    assert "CpuOptions" not in run_params(plain, "c8id.2xlarge", {}, "", "token")
    script = bootstrap(TICKET, nested)
    ast.parse(script)
    assert "KVM = True" in script
    assert "KVM = False" in bootstrap(TICKET, plain)


def test_a_machine_has_the_role_that_its_template_names() -> None:
    asked = run_params(Ec2TemplateSettings(instance_types=["x"], instance_profile="cache"), "x", {}, "", "token")
    assert asked["IamInstanceProfile"] == {"Name": "cache"}


def test_no_build_outside_the_sandbox_runs_beside_a_role() -> None:
    template = Ec2TemplateSettings(instance_types=["x"], instance_profile="cache")
    pool = ProvisioningPoolSettings(
        name="tests", template="t", systems=["x86_64-linux"], single_use=True, slots=1, allow_no_chroot=True
    )
    with pytest.raises(ValueError, match="AWS credentials"):
        ProvisioningSettings(ec2=Ec2Settings(region="r", templates={"t": template}), pools=[pool], provider="ec2")


def test_no_machine_gets_a_role_that_its_template_does_not_name() -> None:
    """A role is the template's own word: the machine then closes the metadata service, or does not start."""
    every = Ec2TemplateSettings(
        instance_types=["c8id.2xlarge"], subnet_id="subnet-1", security_group_ids=["sg-1"], nested_virtualization=True
    )
    assert "IamInstanceProfile" not in run_params(every, "c8id.2xlarge", {"a": "b"}, "x", "token", "eu-north-1a")


def test_a_builder_on_a_store_volume_collects_garbage_and_stops_at_the_notice() -> None:
    template = Ec2TemplateSettings(
        instance_types=["c7g.xlarge"], store_volume=Ec2StoreVolumeSettings(size_gib=300, gc_max_age=3600)
    )
    script = bootstrap(TICKET, template, "vol-0abc")
    flags = "['--gc-max-age', '3600', '--gc-target-usage', '0.8', '--gc-high-watermark', '0.9', '--spot-notice']"
    assert f"STORE_FLAGS = {flags}" in script
    assert "*STORE_FLAGS," in script
    # No capacity in the volume's zone: the launch goes on with a fresh store, which needs neither.
    assert "STORE_FLAGS = []" in bootstrap(TICKET, template)


def test_a_store_volume_collects_before_it_is_full() -> None:
    with pytest.raises(ValueError, match="hysteresis"):
        Ec2StoreVolumeSettings(size_gib=300, gc_target_usage=0.9, gc_high_watermark=0.9)


def test_the_bootstrap_never_stops_the_lifetime() -> None:
    script = bootstrap(TICKET, Ec2TemplateSettings(instance_types=["c7g.xlarge"]))
    assert script.count("pynixd-max-lifetime") == 1, "armed once, and stopped nowhere"


def test_provider_ec2_needs_its_settings() -> None:
    with pytest.raises(ValueError, match="ec2 settings"):
        ProvisioningSettings(provider="ec2")


def test_an_aarch64_template_takes_the_arm64_image_and_the_aarch64_installer() -> None:
    arm = Ec2TemplateSettings(instance_types=["c7g.xlarge"], arch="aarch64")
    assert arm.image_id.endswith("/arm64/hvm/ebs-gp3/ami-id")
    assert arm.installer.endswith("/pynixd-aarch64-linux.tar.zst")
    x86 = Ec2TemplateSettings(instance_types=["c7i.xlarge"])
    assert x86.image_id.endswith("/amd64/hvm/ebs-gp3/ami-id")
    assert x86.installer.endswith("/pynixd-x86_64-linux.tar.zst")
    assert Ec2TemplateSettings(instance_types=["x"], image="ami-1").image_id == "ami-1"
