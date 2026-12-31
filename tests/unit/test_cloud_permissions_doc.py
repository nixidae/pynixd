"""The guide names each AWS permission that pynixd's calls need, and its policy has those of a plain pool."""

from __future__ import annotations

import ast
import inspect
import json
import re
from pathlib import Path
from typing import Final

from pynixd.provisioning import ec2

GUIDES: Final = Path(__file__).parents[2] / "docs" / "guides"
IN_NO_CALL: Final = {
    "ec2:CreateTags": "a launch with tags needs it",
    "ssm:GetParameters": "EC2 looks up the image as the caller",
    "iam:PassRole": "a launch with an instance profile needs it",
}
KEPT_VOLUME: Final = {
    "ec2:DescribeVolumes",
    "ec2:CreateVolume",
    "ec2:AttachVolume",
    "ec2:DescribeAvailabilityZones",
    "ec2:DescribeSubnets",
}


def _called() -> set[str]:
    """The operation of each `self.call("X", ...)` and `self._paged("X", ...)` in the provider."""
    return {
        f"ec2:{node.args[0].value}"
        for node in ast.walk(ast.parse(inspect.getsource(ec2)))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in {"call", "_paged"}
        and node.args
        and isinstance(node.args[0], ast.Constant)
    }


def _documented() -> set[str]:
    guide = (GUIDES / "cloud-builders.md").read_text()
    table = guide.partition("### For your pynixd")[2].partition("```")[0]
    # A permission in back quotes: `ec2:RunInstances`, not `resolve:ssm:` or `instance_store`.
    return set(re.findall(r"`((?:ec2|ssm|iam):[A-Z][A-Za-z]+)`", table))


def _allowed(name: str) -> set[str]:
    statements = json.loads((GUIDES / name).read_text())["Statement"]
    return {
        action
        for one in statements
        for action in ([one["Action"]] if isinstance(one["Action"], str) else one["Action"])
    }


def test_the_guide_has_each_permission_and_no_other() -> None:
    called = _called()
    assert {"ec2:RunInstances", "ec2:DescribeInstances"} <= called, "the search still finds both kinds of call"
    assert _documented() == called | IN_NO_CALL.keys()


def test_the_policy_has_all_but_those_of_a_kept_volume() -> None:
    assert _allowed("cloud-builders-policy.json") == _documented() - KEPT_VOLUME
