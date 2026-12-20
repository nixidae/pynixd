"""Each shape of derivation in a build pod: fixed-output, structured attrs, floating content-addressed. nixidae/nixidae#1967.

The functional suite sends the same shapes (`tests/_conftest/shapes.py`) to the local sandbox, the ssh builder,
the reverse builder and the build VM. A pod without a runner container has no network, so it refuses a
fixed-output build (`build_pods.plain_pod_refusal`, nixidae/nixidae#1694); this test's templates have no runner.
"""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING

from daemon_helpers import as_tester
from shapes import Shape, expression, said
from vivarium_runner import MachineError

REFUSAL = "a build pod without a runner has no network for a fixed-output build"

if TYPE_CHECKING:
    from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    cp, settings = vms.cp, vms.settings
    await cp.wait_for_unit("pynixd.service")
    builder = f'"${{builtins.storePath "{settings["busybox"]}"}}/bin/sh"'
    for arm, feature in (("pod", settings["podBuildFeature"]), ("farm", settings["podFarmFeature"])):
        for shape in Shape:
            expr = expression(
                shape, f"{arm}-{shape}", builder=builder, extra=f'requiredSystemFeatures = [ "{feature}" ];'
            )
            command = "nix-build --extra-experimental-features ca-derivations --no-out-link --expr"
            if shape is Shape.FIXED:
                done = await cp.execute(f"su - tester -c {shlex.quote(f'{command} {shlex.quote(expr)}')}", timeout=600)
                if done.returncode == 0 or REFUSAL not in done.stdout + done.stderr:
                    raise MachineError(f"[cp] {arm}: a pod without a runner took a fixed-output build: {done}")
                print(f"[test] {arm}: a pod without a runner refused a fixed-output build")
                continue
            out = (await as_tester(cp, f"{command} {shlex.quote(expr)}", timeout=600)).strip()
            text = (await cp.succeed(f"cat {shlex.quote(out)}")).stdout
            if said(shape) not in text:
                raise MachineError(f"[cp] {arm}: the {shape} output holds {text!r}")
            print(f"[test] {arm}: a {shape} build ran in a pod: {out}")
