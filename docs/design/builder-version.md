# A rented machine runs the version that rents it

Status: deferred, 2026-12-28, not built. The maintainer wants another direction, see nixidae/nixidae#2373.

## The problem

A pool's machine downloads an installer at boot and runs the pynixd in it. By default that is the file that nixidae's
`main` released last. So the controller and its machines run different versions on most days, and nobody tested that
pair. Three faults follow:

- **A machine that never joins.** A builder refuses a join ticket with a field that it does not know. The machine ends,
  and the pool rents again, after a wait of 30 seconds that doubles to 10 minutes.
- **A change with no deploy.** A bad `main` reaches each pool at its next launch.
- **No way back.** The old file is gone.

A commit that is not on `main` yet, such as a security fix before it is public, has no installer at all.

Measured on 2026-12-28:

| what | value |
| --- | --- |
| the installer, zstd, x86_64 and aarch64 | 163 MB and 174 MB |
| to build it on a GitHub runner, x86_64 and aarch64 | 381 s and 749 s |
| its store path, by evaluation alone | about 5 s of CPU for each system |
| store paths that an installer shares with a controller on another nixpkgs | 0 of 176 |

## What exists

- **`installer_url` and `installer_sha256`** in each template. The machine compares the whole file with the digest
  before it unpacks a byte (`tests/provisioning/ec2_installer_digest.py`).
- **Named public installers.** `pynixd-installer.yml` runs once a day and by hand. It puts the Linux files into the
  release `pynixd-installers`, under the hash of their store path, and deletes them after 90 days.
- **Limits of the boot.** `bootstrap_deadline` and `launch_timeout` end a machine that does not get ready.

So a template can name the right file today, and pynixd holds the machine to it. Nothing makes that file for the version
of the controller, and nothing says when the name is old.

## Design

pynixd does not change. One tool and one file in the host's configuration do the work.

**1. The deploy makes the file.** The tool `publish-installer` runs before the switch, from the source that the
controller will run. For each system:

1. It evaluates the store path of `internal.installer`. When the JSON file of step 4 names that path, it is done: no
   build, no upload.
2. It builds the installer (section 3) and computes the SHA-256 of the file.
3. It uploads the file to a private bucket as `<prefix>/<sha256>-<system>.tar.zst`. The upload is one `PutObject` with
   `ChecksumSHA256`, so the bucket refuses a damaged file. With `If-None-Match: *` it replaces nothing.
4. It writes `{url, sha256, out_path}` for the system into a JSON file beside the host's configuration, by a rename.

The configuration reads the JSON file into the templates. That builds nothing, so an x86 host needs no ARM builder for
its own system.

**2. Evaluation says when the file is old.** The host's configuration evaluates the store path of `internal.installer`
from the same nixidae source, and compares it with `out_path`. A difference is a NixOS warning, before the switch, to the
person who can act. The store path covers all that the installer has: pynixd's packages, the installer's own scripts, each
dependency and patch, and Nix.

A difference does not stop the switch. An older version works in most cases, and a missing ARM builder must not hold a
fix for the controller.

No machine reports its version. With a digest, it can run only the file that the configuration names.

**3. Who builds the file.** It runs as root on each later machine. So it may come only from a store that the operator
trusts as much as the controller's own:

- *x86_64*: the controller's own store. Its system comes from there too, so this adds no trust.
- *aarch64*: an empty store root on one ARM machine that the operator names. The tool builds there and copies back the
  tarball only. The root takes paths from public caches, with their signatures, and sends no build on. Nobody else
  writes to it. The tool deletes it after the copy, or keeps it for the next run.

Two simpler ways do not hold the rule. A plain build goes to any builder of the system that the scheduler picks, a
shared public one or a rented one too. A build in the machine's normal store uses what is valid there and does not build
it again, whoever built it.

*The narrowest access to that machine:* a key of its own, for a user of its own that is not in `trusted-users`, with
`restrict,from="<address of the controller>",command="..."` in `authorized_keys`. The command is `nix-daemon --stdio
--force-untrusted` with the store root, the caches, `require-sigs` and an empty `builders`. So the key's holder chooses
none of them. They get no shell, no forwarding and no other address. They can start sandboxed builds, which take the
machine's CPU, memory and disk, and fixed-output builds, which reach what the machine's network reaches. They cannot
touch the machine's normal store or become root, unless Nix or the kernel has a fault.

Measured: such a daemon ignores the client's `sandbox` and `substituters`. Not proven yet: a whole build in such a root.
**The first version of the tool builds x86_64 only.** ARM machines keep the file that they have, with the warning.

**4. Who may read and write the bucket.** Its policy lets the machines' own network read, through the S3 endpoint of
that network. So no machine holds a credential, and no other address can read. The policy has one statement, an `Allow`
of `s3:GetObject` on `<prefix>/*` with `aws:SourceVpce` equal to the endpoint. It has no `Deny`, so nobody can lock
themselves out, and no `ListBucket`. The block of public access stays on.

The deploy's key has `s3:PutObject` on the prefix and nothing else, with the condition `s3:if-none-match`: a stolen key
cannot replace a file. The digest is in the controller's configuration. So a party that writes to the bucket can stop
new machines, and cannot run code on them.

**The digest of a public file.** A pool that names a public file needs a digest too. The hash of the downloaded file
proves only that the download is complete. Build the same commit and compare the hashes. The release has no attestation
today, and whether two builds give the same bytes is not measured. When neither proves the file, set no digest and keep
the warning.

**5. The tool deletes nothing.** A deploy that changes pynixd adds 0.34 GB, about one cent a month. Each way to delete
needs to know what every live and every older configuration names, and a mistake stops a pool. When the cost matters, use
the bucket's own rule: one fixed name for each system, versions on, addresses with `versionId`, and
`NoncurrentVersionExpiration`. Its clock starts when a file is replaced, so it never deletes the current one.

## When something is missing

| case | what happens |
| --- | --- |
| no ARM builder | The tool writes the x86_64 entry, keeps the old ARM entry, names ARM and exits 1. The switch can go on. ARM machines run the older version, and evaluation warns |
| an upload fails | The entry keeps its old value. As above for that system |
| an urgent switch | It goes first, with the old files. The tool runs after it. The new entries need one more switch, which ends rented machines as each restart does |
| the file is gone from the bucket | Each machine ends in its first minute. The first hour has about 9 rounds, later ones 6, each of up to `max_instances` machines |
| a pool on GitHub Actions | It cannot read the bucket. It names a public file, with a digest as in section 4. That needs a commit on `main` and a run of the workflow for it. After 90 days the file is gone: name a newer one, or a copy |
| a Mac pool | The deploy has no Mac build, and the release has no named Mac file today. It stays on the default |

## Ways not taken

| way | why not |
| --- | --- |
| The controller sends its version after the machine joined, and the machine starts it | It needs a first exchange that each old installer speaks for ever, a reservation of the token, a fixed host key and a fallback unit |
| The machine fetches the version from a binary cache at boot | The machine needs a Nix first, so it downloads a whole installer before that |
| The public release for all pools | Good for a commit on `main`. It publishes an unlanded fix, and it deletes by age |
| The controller's host serves the file | For x86_64 it needs no bucket, and generations keep the file. But it sends 174 MB for each launch, about 19 s at the 9 MB/s measured from one such host. ARM still needs the tool |
| Links that the controller signs for each launch | Signing is local and takes under 1 ms. Only a pool outside the network needs it, and there is none with this need. A GitHub Actions run shows its inputs, so the link would be public there |
| The controller looks for the file before it rents | It adds a wait to each launch, and the policy must let the controller read. The tool knows the result of the upload, and nothing deletes |
| Each builder registers its version, and `pynixd state` shows it | With a digest, the configuration says it already. Without one, evaluation warns. nixidae/nixidae#895 asks it for every builder |
| Fall back to the newest public file | The machine would run a file that nobody chose |

## Owners

| state or task | owner |
| --- | --- |
| a file in the bucket | the tool writes it once. Nobody deletes it |
| the JSON file | the tool writes it, and the operator commits it |
| tasks, locks, tables in pynixd | none new |

## Waits

pynixd gets no new wait. The first two rows are today's.

| wait | normal end | other side is silent, slow, dead or wrong | limit |
| --- | --- | --- | --- |
| machine: download | the end of the file | Silent: 60 s for each read. Slow: the limits. Cut: `read` gives no error (measured), and the digest refuses the file. Another file: the digest. A missing file, which answers 403 without `ListBucket`: at once. Each one powers the machine off | `launch_timeout`, 180 s from the launch, or `bootstrap_deadline`, 180 s from the start of the set-up. With the defaults, the first comes first |
| controller: machine joins | registration | The machine ends: `gone` at the next list. It hangs: `launch-timeout` | `launch_timeout` |
| tool: build | the build | The operator stops the tool, and the JSON file is as before | none, as for each build |
| tool: a request to the bucket | the answer | An error or the limit, and the entry stays | 60 s without progress, 15 minutes in all |
| two tools at once | both upload the same bytes, or different names | 412: the file is there. 409: the other upload runs, try again, three times. The later rename wins, and the commit shows it | the same |

The controller restarts while a machine boots: the next start ends the machine, as today.

## What one bad party can do

- **A client or a builder** has no influence on the version.
- **The bucket** can be down or deleted. New machines of the pools that name it do not start. Other pools and stores go
  on.
- **A build that can open connections** can fetch the file from the machine's network. That is each fixed-output build,
  and each build of a pool with `allow_no_chroot`. The file has no secret, but it can have a fix that is not public yet.
  So a pool that uses the bucket takes builds only from clients that may see that.
- **The holder of the write key** can fill the bucket and stop new machines.

## Upgrade and way back

- **Both versions at once.** A restart ends each rented machine, and a hand-over is refused while one runs. After a
  kill, a machine that boots can still join for a moment, until the new controller ends it. Two controllers have their
  own owner names, configurations and machines.
- **Way back.** The older generation has the older configuration, which names its own file. That file is still there.
- **A store volume.** It outlives the machine. After a schema step that is not additive, the older version refuses the
  volume's store, and no machine of that pool joins. Delete the volume, or go forward. This is true today, and happens
  more often when versions move with each deploy.
- **Out of the design:** set the two fields by hand, or remove them. pynixd knows nothing of the tool.

## Steps

1. The bucket: its policy, the policy of the deploy's key, and the S3 endpoint in the network of each template, in the
   bucket's region. By hand: a machine reads; the deploy's key writes, and cannot replace, delete or list; a request from
   elsewhere gets 403; the policy does not count as public.
2. The tool, the JSON file and the warning.
3. The guide `cloud-builders`: the tool, the 90 days, the store volume. And the step to check after a security fix:
   rented machines get it only when the tool ran and the switch after it is done.

## Tests

Each fault is seen first, without the correction.

| what | test |
| --- | --- |
| a second run with the same source | unit: no build and no upload |
| the upload is cut, refused, silent, or answers 412 or 409; the tool is stopped after each step | unit: the JSON file is the old one or the new one, and never names a file that is not there |
| the ARM build fails, or its store does not answer | unit: the x86_64 entry is new, the ARM entry is old, exit 1 |
| a damaged upload | unit, with a checksum check added to the suite's S3 server: moto 5.2.2 accepts a wrong `ChecksumSHA256` (measured). Once by hand at the real bucket, with a wrong digest |
| the ARM build goes only to the named store | unit: the exact command. By hand, once: with another ARM builder open, it gets nothing |
| the warnings | a check that evaluates: equal, other path, no entry, no digest |
| a slow download | EC2 guest test, with `launch_timeout` far above `bootstrap_deadline`: the machine powers itself off, and a second pool builds meanwhile |
| the whole | by hand, once: one machine of each Linux system from the bucket, and its first build |

The digest itself has its test already.

## Decided

1. **A template with no digest gets a warning**, at evaluation too, and is never refused. The default address changes its
   content, so it can never have a digest. A refusal could keep a daemon from its start because of a pool that nobody
   uses that day.
2. **The bucket is a new one** for installers only, private, in the region of the machines.
