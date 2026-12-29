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
from typing import TYPE_CHECKING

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
    INSTANCE_STORE,
    STORE_VOLUME_ID_TAG,
    STORE_VOLUME_TAG,
    Ec2Provider,
    bootstrap,
    client_token,
    machine,
    notice_of,
    run_params,
    store_device,
)
from pynixd.provisioning.provider import Machine, MachineState, NoCapacity, ProviderError, StillHeld

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

NS = 'xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"'
TICKET = json.dumps({"token": "secret-token", "system_features": ["big-parallel"], "max_jobs": 4})


def _error(code: str) -> web.Response:
    body = f"<Response><Errors><Error><Code>{code}</Code><Message>m</Message></Error></Errors><RequestID>x</RequestID></Response>"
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
    runner = web.AppRunner(app)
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
    call = fake.calls[0]
    assert fake.signed == [True]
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
    assert [call["InstanceType"] for call in fake.calls] == ["c7i.xlarge", "m7a.xlarge"]
    assert fake.calls[0]["ClientToken"] != fake.calls[1]["ClientToken"]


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
    assert len(fake.calls) == 1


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

    await provider.launch("big", BIG_TAGS, TICKET)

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

    await provider.launch("big", BIG_TAGS, TICKET)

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


def _settings(*pools: ProvisioningPoolSettings) -> ProvisioningSettings:
    return ProvisioningSettings(
        provider="ec2",
        ec2=Ec2Settings(
            region="eu-north-1",
            templates={
                "big": Ec2TemplateSettings(
                    instance_types=["c8g.metal-48xl"], store_volume=Ec2StoreVolumeSettings(size_gib=300)
                )
            },
        ),
        pools=list(pools),
    )


def _pool(name: str, max_instances: int = 1) -> ProvisioningPoolSettings:
    return ProvisioningPoolSettings(name=name, template="big", systems=["aarch64-linux"], max_instances=max_instances)


def test_a_store_volume_serves_one_builder() -> None:
    _settings(_pool("one"))
    _settings(_pool("off", max_instances=0))
    with pytest.raises(ValueError, match="max_instances above 1"):
        _settings(_pool("two", max_instances=2))
    with pytest.raises(ValueError, match="pools"):
        _settings(_pool("a"), _pool("b"))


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


def test_the_client_token_is_one_per_launch_and_type() -> None:
    tags = {"pynixd-instance": "a"}
    assert client_token(tags, "t1") == client_token(dict(tags), "t1")
    assert client_token(tags, "t1") != client_token(tags, "t2")
    assert client_token(tags, "t1") != client_token({"pynixd-instance": "b"}, "t1")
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


def test_no_machine_gets_an_instance_role() -> None:
    """Any build can ask the metadata service for the role's keys, one outside the sandbox most of all."""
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
