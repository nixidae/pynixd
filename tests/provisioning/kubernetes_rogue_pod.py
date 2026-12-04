"""A build pod that pushes paths of its own to central instead of registering. nixidae/nixidae#1560, spike.

The pod's program, not a phase: the `rogue` template runs it with pynixd's
venv Python. Its job holds a join ticket and, for a build without
`recursive-nix`, no key for central's SSH listener. It adds two paths of its
own to a chroot store and tries to copy each to central with a key of its own
making. Central refuses both, and the pod ends without registering.
"""

from __future__ import annotations

import os
import sys

import anyio

from pynixd.build_job import JOB_NAME, KEY_NAME, Job

WORK = anyio.Path("/build")
FORGED = "0" * 32
CENTRAL_SSH = 2234


async def main(job_dir: anyio.Path) -> int:
    job = Job.model_validate_json(await (job_dir / JOB_NAME).read_text())
    print(f"rogue: job key {'present' if await (job_dir / KEY_NAME).exists() else 'absent'}", flush=True)
    key = WORK / "key"
    await anyio.run_process(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)])
    foreign = WORK / "foreign.txt"
    await foreign.write_text("not an output of the granted derivation\n")

    added = await anyio.run_process(["nix", "store", "add-file", "--store", str(WORK / "rogue"), str(foreign)])
    content_addressed = added.stdout.decode().strip()
    claimed_path = f"/nix/store/{FORGED}-rogue"
    forged = WORK / "rogue" / claimed_path.removeprefix("/")
    await forged.mkdir(parents=True)
    await (forged / "claim").write_text("a path no derivation names\n")
    await anyio.run_process(
        ["nix-store", "--store", str(WORK / "rogue"), "--register-validity"], input=f"{claimed_path}\n\n0\n".encode()
    )
    host = job.ticket.acceptor_host
    ssh_options = f"-p {CENTRAL_SSH} -i {key} -o IdentitiesOnly=yes -o StrictHostKeyChecking=no"
    for path in (content_addressed, claimed_path):
        print(f"rogue: added {path}", flush=True)
        copied = await anyio.run_process(
            ["nix", "copy", "--from", str(WORK / "rogue"), "--to", f"ssh-ng://pod@{host}", path],
            check=False,
            env={**os.environ, "NIX_SSHOPTS": ssh_options},
        )
        print(f"rogue: nix copy exited {copied.returncode}", flush=True)
        print(copied.stderr.decode(errors="replace"), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(anyio.run(main, anyio.Path(sys.argv[1])))
