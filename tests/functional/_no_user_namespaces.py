"""Two builds under `enforce_sandbox`, the second after the kernel refuses further user namespaces.

`python -m tests.functional._no_user_namespaces ROOT OUT`, run under `unshare --mount --map-root-user`, writes one
`{"rc", "output"}` per build to OUT as JSON. `user.max_user_namespaces` belongs to the user namespace that `unshare`
made, so the rest of the machine keeps its own.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import anyio

from tests._conftest.reference_daemon import Side
from tests.conftest import run_subproc
from tests.functional.test_build_without_sandbox import ALONE, PROBE, _drv, _serve

# Root with a `build-users-group` builds as users this namespace does not map, and it denies `setgroups`.
LINES = "build-users-group =\nrequire-drop-supplementary-groups = false"


async def run(root: Path) -> list[dict[str, object]]:
    results: list[dict[str, object]] = []
    async with _serve(
        root,
        Side.pynixd,
        "true",
        enforce_sandbox=True,
        extra_env={"NIX_CONFIG": LINES},
        # The server of the PostgreSQL lane is a fixture of the pytest process, not of this one.
        postgres=None,
    ) as (nix, env, _state):
        for name in ("before", "after"):
            if name == "after":
                await anyio.Path("/proc/sys/user/max_user_namespaces").write_text("0")
            rc, _out, _err, both = await run_subproc(
                [*nix[:1], "build", *nix[1:], "--no-link", "--print-build-logs", "--expr", _drv(name, PROBE)],
                expected_retcode=None,
                env=dict(env),
                nix_config=ALONE,
            )
            results.append({"rc": rc, "output": both})
    return results


def main() -> None:
    root, out = Path(sys.argv[1]), Path(sys.argv[2])
    out.write_text(json.dumps(anyio.run(run, root)))


if __name__ == "__main__":
    main()
