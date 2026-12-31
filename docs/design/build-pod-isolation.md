# Build pods: one store per container, the reverse builder as the channel

Status: built, as the store type `kubernetes-build-pods`. The facts are from 2026-12-03, before the
design: each has a citation, and "today" in them is that date. "Implementation state" and "Design" say
what was built. Paths are relative to the nixidae repository root.

## Goals (2026-12-03)

1. **Correctness first.** No throughput work on build pods until these goals hold.
2. **One store per container.** The build container's `/nix` holds only what Nix's own build sandbox
   would hold: the derivation's input closure, and nothing of pynixd's closure.
3. **The controller sees the build store under `/build`**, so that it can place inputs and collect
   outputs.
4. **No log path through the Kubernetes API.** The controller does not follow pod logs with kr8s, and
   central does not either. Log lines travel as Nix protocol log messages.
5. **The pod's own connection carries the build.** Use the reverse builder "practically as is": the pod
   dials central and registers. A field in the first exchange says "build this derivation here", with a
   token against forgery. Standard, tested code paths are preferred over pod-specific ones.

## Facts: the build pod today

### Templates

`nixkube/kubenix/build-pods.nix` defines three templates. Central tries them in this order: NRI-store,
then CSI, then runner (`:398-401`).

| Template | Store of the build | Sees pynixd's closure | Log path |
| --- | --- | --- | --- |
| `buildpods-<system>-nri-store` (sibling) | one `/nix` shared by both containers, on an emptyDir | yes | stdout, then central follows it with kr8s |
| `buildpods-<system>` (sibling, CSI) | one CSI `/nix` shared by both containers | yes | the same |
| `buildpods-<system>-nri` (runner, nodes with `nixkube/userns=false`) | its own `/nix/store`: the inputs and a shell | no | runner tty, then `runner_wait` via the API, then the controller's stdout, then kr8s |

- **Shared store, sibling.** One volume set in the common `container` attrset is mounted by both
  containers (`build-pods.nix:69-95`). On the NRI route, the pod store is keyed by the pod annotation
  alone (`nixkube/pkgs/nixkube/src/nri/pod_store.py:68-86`). The closure comes from
  `extract_pod_store_paths`, which reads only the pod annotation `nixkube/pod`
  (`nri/annotations.py:44-47`). The docstring says the store is "shared by its containers"
  (`pod_store.py:2,12-17`).
- **What the shared store holds.** `farm_references` holds the inputs plus every store path the template
  names (`pynixd/pynixd/store/build_pods.py:99-102`). `template_store_paths` scans the whole pod JSON
  (`pynixd/pynixd/provisioning/kubernetes.py:803-808`), so pynixd's venv, Nix and coreutils are in it.
- **Why the sandbox container needs pynixd.** It runs
  `${pynixd-cli.venv}/bin/python -I -m pynixd_store.builder.sibling run /build/sibling`
  (`build-pods.nix:211-218`). That runner starts `pynixd_store.builder.child` with `sys.executable`
  (`pynixd/pynixd-store/src/pynixd_store/builder/sibling.py:242`).
- **What a chrooted build sees.** Only its inputs: `pathsInChroot` binds each input
  (`builder/local.py:589-597`). A build without the chroot also goes to the sibling site
  (`builder/site.py:703-705`). It then sees the whole shared `/nix`, pynixd included (inferred from
  those lines).
- **The runner template already meets goals 2 and 3, on CSI only.**
  - The `runner` container mounts no `/nix` (`build-pods.nix:341-353`).
  - NRI's `sandbox_adjustment` binds `<farm>/runner/nix/store` at `/nix/store`, and the shell at `/bin/sh`
    (`nri/sandbox.py:144-160,196-218`).
  - Its closure is `runner_references`: the inputs and the shell (`build_pods.py:109-113`).
  - The controller sees that store at `RunnerSandboxSpec.root = /nix/runner`
    (`pynixd/pynixd/config.py:555-564`), and collects outputs with `chroot_root=runner.root`
    (`local.py:1155`).
  - The NRI-store route refuses runner pods: "nixkube's NRI store has no runner store"
    (`kubernetes.py:977-979`).
  - Decided by the maintainer on 2026-11-25: "the runner's store is as close to Nix's sandbox as possible"
    (`pynixd/docs/design/build-pods.md:484-495`).

### Controller and build container

- **Sibling.** No `shareProcessNamespace`. The two containers share the `/build` emptyDir.
  - `SiblingSite.launch` runs `sibling wait`, which sends a JSON job over `/build/sibling/sandbox.sock`
    (`site.py:548-602`; `sibling.py:42-49,165-179`).
  - `sibling run` opens a pty and runs the child. It forwards the bytes as `L` records and the exit as an
    `E` record, and writes the cgroup usage to the spec's `usage_file` (`sibling.py:211-291`).
  - Recursive Nix uses a control socket in the shared build directory (`site.py:571-581`).
- **Runner.**
  - Central writes the builder's argv and env into the pod spec (`kubernetes.py:1024-1033`).
  - A postStart hook holds the runner back until `/build/runner-ready` exists (`build-pods.nix:311-318`).
  - `runner_wait` follows the runner's log through the API and watches the pod for its exit
    (`pynixd/pynixd/provisioning/runner_wait.py:70-117`). For that the pod needs a ServiceAccount with
    `pods/log`, and egress to the API server (`build-pods.nix:276-281,703-760`).
  - Measured: a sidecar cannot read the builder's output across uids, so the builder runs as the
    controller's uid (`docs/design/build-pods.md:460-479`).

### How the build's log and result reach central

- **The only path is the Kubernetes API.**
  - The pod's SSH connection to central carries the job fetch, the copies and the recursive proxy, and
    no log (`pynixd/pynixd/pod_build.py:158-188`).
  - The pod writes every log line, its result, its usage and its seconds as text lines on stdout
    (`pod_build.py:71-88,192-198`; prefixes at `build_job.py:134-137`).
  - Central follows the `pynixd` container's log with kr8s (`kubernetes.py:532-543`), parses those lines
    (`build_pods.py:527-542`), and falls back to the termination message (`build_pods.py:543-557`).
  - This needs RBAC on `pods/log` (`build-pods.nix:623-624,683-686`).
- **Unprivileged access to a sibling container's stdout** (Kubernetes mechanics, not measured here):
  - The runtime's shim owns the FIFO behind a container's stdout and writes it to `/var/log/pods/...` on
    the node.
  - Another container can read it only through a hostPath of that directory.
  - With a shared PID namespace, it can open `/proc/<pid>/fd/1`, but that takes bytes away from the shim.
  - So a build's output should not go through stdout. The build container's first process passes it to
    the controller through the shared `/build` volume, as `sibling run` does now with `L` records.

### The chroot steps on the NRI route

1. **`nri/server.py:467-492`.** The OCI createRuntime hook is `coreutils chroot <NODE_ROOT> wait`.
   - `wait` is nri-wait, a Python program that uses pyzmq.
   - The hook runs in the host's mount namespace, so the chroot makes its interpreter's store paths
     resolve.
   - A static binary would need no chroot here (2026-12-03).
2. **`nri/mount.py:405-425`.** fchdir and chroot into the container's rootfs after `setns`, before
   pivot_root. This is how `/nix` is attached; it is not about Python.
3. **`nri/pod_store.py:146-186`.** The writer chroots into the pod's emptyDir and drops to the pod's uid.
   This keeps links the pod planted from redirecting root's writes (nixidae/nixidae#1835).

## Facts: what a second store per container takes

Paths in this section are under `nixkube/pkgs/nixkube/src/` unless they begin otherwise.

### Per pod and per container on the NRI route

- **Per pod:**
  - the annotation `nixkube.nixidae.org/store-volume` (`nri/pod_store.py:45,75`);
  - the emptyDir it names (`pod_store.py:85`);
  - the closure in `nixkube/pod` (`nri/annotations.py:45-48`);
  - the database, the bind targets and `READY`, written once and locked per disk
    (`pod_store.py:108-119`; `nri/server.py:855-860`).
- **Per container:**
  - the mount worker's binds and the attach (`server.py:869`);
  - the owner, which is this container's uid (`pod_store.py:83-86`);
  - the check that what the container names lies inside the pod's closure (`server.py:849-854`);
  - the gc roots (`server.py:848`).
- **The attach destination is fixed at `/nix`** (`nri/mount.py:427-431`).
- **NRI gives only pod annotations.** A per-container setting is a pod annotation keyed by
  `req.container.name` (`annotations.py:78-125`).
  - Trap: `nixkube/<container>(@sys)?(-.*)?` is already parsed as that container's paths and store
    mounts (`annotations.py:26,40,51-75`).
  - New keys therefore take the `nixkube.nixidae.org/` prefix.

### A second container does not see the first one's binds

- The mount worker binds the closure in a namespace of its own, with `/` private, and the namespace ends
  with the worker (`pod_store.py:4-7,16-17`; `nri/farm.py:15-19,84-86`).
- What stays on the emptyDir is the database, empty bind targets, copied links and the outputs.
  - Tested on CSI: `nixkube/tests/nixos/csi-farm-disk.nix:140-153`.
  - Tested on the UML suite: `nixkube/nix/uml/phases/buildpods.py:144-146`.
- So a controller that only mounts the build container's emptyDir at `/build/nix` sees:
  - the outputs;
  - a database that calls every input valid, over empty inputs.

  A store opened there would trust that database and read empty files.
- The nri-store template already mounts that emptyDir read-only at `/store-disk` in both containers
  (`nixkube/kubenix/build-pods.nix:78-84,234`). This view is untested (inferred).

### The runner store on CSI

- The binds are in the namespace kubelet sees, so a volume publish carries them to the controller at
  `/nix/runner` (`volume.py:339-443`; `csi/server.py:553-569`).
- The runner's `/nix/store` is an NRI rbind of that node path (`nri/sandbox.py:135-151,209`).
- Every bind lands in the node's mount table: the PID 1 stall of nixidae/nixidae#1832, which `buildpods.py:474-499`
  measures. It does not carry over to NRI, because an NRI adjustment can name only a host path.

### Ways without per-path binds

- **composefs** exists on NRI (`constants.py:167`; `mount.py:382-387`), but not on the pod-store route
  (`server.py:869`, `image=None`).
  - With its upper on the build emptyDir, the controller would see only the outputs and overlay
    whiteouts.
  - A write to the upper while the overlay is mounted is undefined, so the controller cannot place
    inputs.
- **Hard links** are refused by design: the pod could write the node store's inode (`volume.py:151-158`).
- **The controller copies the inputs** (`pynixd/pynixd/pod_build.py:164-166`). It needs no nixkube change,
  but each build copies its whole input closure.

### Shapes

- **A. NRI: one input farm, attached in both containers.**
  - The build container gets the input closure over its own emptyDir, at `/nix`.
  - The controller's worker binds the same closure over the same emptyDir a second time and attaches it
    at `/build/nix`, next to its own `/nix`.
  - Both see readable inputs and the same outputs.
  - Changes:
    - per-container store annotations;
    - a per-container closure check;
    - a list of (tree, destination) pairs in `mount_in_container`.
  - Risks:
    - The second destination must not lie under a pod-writable volume, because the worker creates it as
      root (`mount.py:429`).
    - The disk's owner must suit both containers' uids.
    - The controller's view of the inputs is fixed when it starts.
- **B. NRI: composefs for the build container, outputs only for the controller.** The controller cannot
  place inputs.
- **C. CSI: the runner store for every template.** Mostly exists, but has the cost of nixidae/nixidae#1832.
- **Fallback:** the controller copies the inputs into the build emptyDir. It changes nothing in nixkube.

## Facts: the reverse builder

- **Transport.**
  - The builder dials central's acceptor with `asyncssh.connect_reverse` and acts as the SSH server.
  - Central holds an `SSHClientConnection` per builder, wraps it in a `ReverseStore`, and gives it to the
    scheduler (`pynixd/pynixd/reverse_server.py:1-8`).
  - Builds and copies on it are standard daemon operations, so a build's log lines come back as the
    protocol's own log messages.
- **Registration.**
  - Central runs `pynixd-register` on the builder. The builder answers JSON with `systems`,
    `system_features`, `max_jobs` and an optional `join_token` (`reverse_client.py:178-186,302`;
    `reverse_server.py:237-242`).
  - `reverse_spec` turns that JSON into a store spec (`reverse_server.py:139-165`).
  - A builder that names no system is refused (`reverse_server.py:326-330`).
  - Central probes the builder before it serves (`prove_serves`, `reverse_server.py:344-346`).
- **Admission by token.**
  - `admit` takes the builder in by the join token alone, under the id of its instance. "A token holder
    cannot take another store's id", and a wrong token is refused even from a pinned key
    (`reverse_server.py:103-137`).
  - `JoinTicket.token` admits one registration, and the acceptor stores only its SHA-256
    (`pynixd/pynixd/provisioning/ticket.py:36-55`).
  - `Joiner.join` is "once" (`reverse_server.py:94-96`). The provisioner implements it
    (`provisioning/provisioner.py:530`).
- **What admission returns.**
  - `Admitted` carries `store_id`, `mandatory_features`, `lease` and `pool` (`reverse_server.py:60-70`).
  - A lease goes to the builder with `pynixd-lease` (`ticket.py:26`; `reverse_server.py:73-87`).

- **Admission binds no build.**
  - `Provisioner.join` turns the token into `provisioned-<instance>` and marks the row used, so the token
    registers once (`provisioning/provisioner.py:530-550`; `pynixd-store/src/pynixd_store/provisioning_tables.py:66-74`).
  - `_launch` gets no build id (`provisioner.py:437-467`). Demand is anonymous counts per pool
    (`provisioning/demand.py:50-65`).
  - Before the store serves, central runs an echo build on it (`reverse_server.py:344-353`;
    `store/reverse.py:109-136`).
- **Listeners.** Build pods dial central's SSH server on 2234, and a grant keyed by the pod's key limits
  what they may do (`config.py:1050-1051,1907-1908`; `build_grant.py:34-54`). The reverse acceptor is a
  second listener, on 2235, off by default (`config.py:1084-1126`).

## Facts: the scheduler and a build on a reverse store

### Placing one build on one store

| Mechanism | Today | For one attempt on one pod |
| --- | --- | --- |
| `build.builders` | The only per-build allow-list of remote stores (`allocator.py:565-570`). | Names the pod's store. The local store skips the check (`allocator.py:652-656`), so it can still win. |
| `store.session_only` | The store refuses builds whose client named no builders (`allocator.py:571`). | Keeps the pod off other builds. Its outputs are then not signed (`execution.py:1158-1161`). |
| `single_use` pool | The store drains after its first placement, and ends once its build is done (`scheduler.py:455-457`; `provisioning/decide.py:221-244`). | One build per pod, but not which build. |
| `mandatory_features`, pools | Per pool, not per store (`store/scheduled.py:218-220`; `placement.py:667-680`). | A pool per attempt. |
| `no_schedule` | Keeps a store from every build. | No use. |

- No field pins a build to a store, and none makes a store accept only one build.
- A build that names builders and no pool cannot wait for a store to come: `builder_may_come` is false, and
  the build fails with "no store can build it" (`placement.py:941-948,710-720`).

### Central's side of a reverse build

`Executor.run` takes its generic branch for a `ReverseStore` (`execution.py:685-748`).

- **The build:** `BuildDerivation` with the basic derivation, over the store's build connection
  (`execution.py:962-984`; `store/reverse.py:85-107`).
- **Inputs:** `prepare_build` roots the inputs on the builder, asks it `QueryValidPaths(substitute=1)`,
  and streams the rest with `AddMultipleToStore` (`execution.py:1350-1403`; `store/transfer.py:145-326`).
- **Outputs:** central roots them on the builder, pulls them, signs them and completes the build
  (`execution.py:1088-1197,1405-1448,744-748`).
- **Log:** each STDERR message reaches `_OutputClock.send` and `build.post_log`, which fans it out to the
  client (`execution.py:262-296`; `build_queue.py:370-378`). Structured activities and `BUILD_LOG_LINE`
  results stay whole. The pod path today flattens them to text (`pod_build.py:74-81`; `execution.py:889`).
- **Liveness:** the pod's beat, and a question over a new session when it stops ([](liveness.md), parts A and B); a builder
  that is gone raises `BuilderGone`, and the build is retried elsewhere (`execution.py:1006-1056,750-764`).

### The pod's side of a reverse build

- The reverse initiator answers `nix-daemon` with a `DaemonProxy` session (`reverse_client.py:292-347`).
- `BuildDerivationHandler` calls the local store in proxy mode (`handlers/build_derivation.py:58-66`).
- `LocalDBStore.build_here` runs the build in a `BuildActivity`. Each line goes out as
  `LogResult(BUILD_LOG_LINE)` on the session (`store/local_db.py:953-1004,1178-1260`; `activity.py:72-129`).
- The site is the pod's `runner_sandbox` or `sibling_sandbox` (`local_db.py:992-1004`; `builder/site.py:681-705`).
- Settings that `build_one` sets and the reverse pod also needs: the OOM retry and core count, the
  restricted recursive server, and `without_probe` (`pod_build.py:163,172-177,202-210`).

## Decided (2026-12-03)

- **Store shape: A.** On the NRI route, nixkube's mount worker binds the input closure over the build
  container's emptyDir twice:
  - at `/nix` in the build container;
  - at `/build/nix` in the controller.
- **Listener: the reverse acceptor, 2235.** The pod registers there with a join ticket bound to its
  attempt. The grant on 2234 stays only for a derivation that needs `recursive-nix` (2026-12-04).

## The build container's output without stdout

Decided (2026-12-03): "a tiny rust launcher that's impurely mounted into /bin/launcher … A single
static Rust binary is an ok deviation if it makes the rest of the architecture better." The store stays as
close to Nix's sandbox as possible. The launcher lives outside `/nix`.

- The build container's first process is `/bin/launcher`: static Rust, no store references, no chroot.
- The controller makes a FIFO and an exit file in `/build`.
- The first process:
  1. waits for `/build/runner-ready`, as the postStart hook does today;
  2. opens the FIFO as fds 1 and 2;
  3. runs the builder;
  4. writes its exit status to `/build/exit`.
- The controller reads the FIFO and sends each line as `LogResult(BUILD_LOG_LINE)` in the
  `BuildDerivation` stream.
- The builder already runs as the controller's uid (`docs/design/build-pods.md:477-479`), so the FIFO
  needs no wider mode.
- This removes `runner_wait`'s API follow, the build pod's ServiceAccount, and its egress to the API
  server.
- What the builder sees that Nix's sandbox lacks: `/bin/launcher`, and the shared directory at `/.launch`
  (`LAUNCH_DIR`). Both are outside `/nix`.

## Implementation state

| Piece | State |
| --- | --- |
| nixkube: per-container pod store and `sees.<container>` | committed; unit tests; UML `_check_seen_store` passes (2026-12-03): the build's store holds its 5 closure paths alone, and the controller sees it at `/build/nix` with the output |
| `pynixd-launcher` | committed; `passthru.tests.contract` passes |
| nixkube: the build container on NRI as Nix's sandbox | committed; UML `_check_sandbox_store` passes (2026-12-03): host localhost, only lo, Nix's filter, no token, five store paths of its own, log over the FIFO |
| pynixd: the controller reads `<dir>/log` and `<dir>/exit` | committed (`runner_sandbox.launch`, `runner_wait.wait_launched`); unit tests; paired by hand with the real launcher. A postStart hook runs beside the container's command, not before it (UML) |
| nixkube template and central: an NRI-store runner pod (own stores, `sees`, launcher, launch dir mount; no API access) | committed (`buildpods-<system>-nri-runner`). UML `_check_runner_build` passes through central (2026-12-03): localhost, 1000:100, no job key, no token, exactly Nix's sandbox store (6 paths), output in order. Two fixes it needed: an output move across the two store mounts (EXDEV, as Nix's `moveFile`), and no fetch of a builder's spec paths, which name its outputs |
| launcher: the builder's output on a terminal | committed. The launcher makes Nix's pseudo-terminal (raw mode, stdin `/dev/null`, `setsid`) and copies it to the FIFO; contract test; UML runner build through central reports `tty=yes stdin=other` (2026-12-03) |
| pynixd: the pod as a one-shot reverse builder | committed (`pod_tokens.py`, `BuildPodStore.attempt`, `RemoteBuild` in `builders.py`, `pynixd build-pod`); unit tests; the UML phase `_check_runner_build` builds through it |

**The build container on NRI as Nix's sandbox.**
- Today the sandbox branch of `CreateContainer` returns before any injection (`nri/server.py:329-360`). It
  binds the runner store of a CSI farm at `/nix/store` (`nri/sandbox.py:144-151`).
- On NRI the branch must instead combine two things:
  - the sandbox's namespaces, seccomp filter and removed kubelet files;
  - the pod-store injection of the container's own closure.
- `/bin/sh` and `/bin/launcher` are read-only binds of single files. Their sources are the node store's
  paths as the runtime sees them (`NODE_ROOT`), because the container's `/nix` is attached later by the
  worker.
- Candidate annotation: `nixkube.nixidae.org/launcher.<container>`, naming the launcher's store path.
  nixkube realises it on the node like any other path.

## Design (reviewed 2026-12-04)

An independent review against the code found that the scheduler already binds one build to one pod: it places
the build on `BuildPodStore`, `Executor.run` sends it to `build_in_pod`, and `BuildPodStore.build` makes one pod
and ends it in its `finally` (`execution.py:665-667,876-914`; `store/build_pods.py:467,498-508,573-581`). The
pod's store therefore never goes to the scheduler. It only has to reach the worker that already waits for it.
The eight scheduler pieces of the earlier candidate drop out: pins, waits, per-build launches and retries
exist already, signing holds for a store that is not `session_only` (`execution.py:1160-1161`), and the echo
probe runs only from `add_store` (`reverse_server.py:344-353`).

1. **The attempt.** `BuildPodStore.build` makes a token per call and keeps only its SHA-256, in an in-memory
   map, as `Grants` keeps keys. A retry is a new call and a new token; the `finally` removes the entry. The
   pod's Secret holds a `JoinTicket`: the token, the acceptor's address and the acceptor's public key (the
   key of `reverse_acceptor.host_key_path`, not the 2234 host key).
2. **The pod dials 2235.** A one-shot `ReverseInitiator` registers with the token and ends when the
   connection closes; it never reconnects.
3. **The acceptor hands the connection to the attempt.** A pod-token joiner, asked before the provisioner,
   pops the hash (single use) and admits under an id the token gives, never the pod's own. `_serve` then
   makes a `ReverseStore`, gives it to the waiting attempt, and waits for the connection to close: no
   `add_store`, no probe, no lease.
4. **The generic remote build.** `Executor.run`'s generic body becomes `_build_remote(build, target,
   charged)`: `target` is the store the operations go to, `charged` the store failures count against.
   `build_in_pod` calls it with the pod's `ReverseStore` and the `BuildPodStore`. The inputs (`prepare_build`:
   substitute, then `AddMultipleToStore`; the farm already holds them), `BuildDerivation` with its log and
   usage, the outputs and their signatures all take the path every remote build takes. `checked_result` stays
   on the response: the pod runs untrusted build code. The `ReverseStore` keeps an id of its own, so a pull
   retry never swaps in `BuildPodStore`, whose `execute` raises.
   The pull is bounded: from a pod, central takes the build's outputs, and a path whose content address names
   it. A recursive build adds such paths, and its outputs refer to them. Any other path that central lacks fails
   the pull, because a pod whose pynixd a build took over could name a forged path. The 2234 grant has the same
   rule, `admitted` in `pynixd/build_grant.py` (`kubernetes_pod_refused.py`, `kubernetes_pod_planner.py`).
5. **Pod failures.** The pod watch stays. Unplaced: `PodUnplaced`. Running but no registration within a
   deadline: `InfrastructureError`, retried. A connection that drops while the watch says disrupted:
   `PodDisrupted`, which counts no failure.
6. **Recursive Nix (2026-12-04: grant only when needed).** A derivation that needs `recursive-nix` also
   gets the 2234 grant key in its Secret, and the pod's restricted recursive server builds at central through
   it, as `build-one` does today. Every other pod holds no grant.
7. **What goes:** `build-one`'s job fetch, the input and output copies over 2234, the stdout line format,
   the result and usage lines, `follow_build_pod` and the termination-message result.

Failure cases, from the review:

| Case | Today | Design |
| --- | --- | --- |
| Never registers | `PodUnplaced`, or an end with no result | The same watch, and a registration deadline |
| Registers twice, replayed token | grant revoked in `finally` | the hash is popped at the first join; the second is refused |
| Forged token | unknown key refused | unknown hash refused; the id comes from central, not `reg["store_id"]` |
| Pod dies mid-build | log breaks; end status decides | keepalive, or the silence of its session, retryable; the watch decides disruption |
| Central restarts | `sweep` deletes the old run's pods | the same; the new process knows no old token |
| Cancellation | `finally` terminates the pod | close the `ReverseStore`, drop the claim, terminate |

A hand-over (`drain` keeps established connections, `instance.py:652-656`) leaves a pod that dials late at
the successor, which lacks its token: that build waits for the registration deadline and retries. The 2234
grant has the same property today.

## Open questions

1. ~~Scheduler pieces~~ Not needed: see the design.
2. ~~Which operation?~~ `BuildDerivation`, through the generic body.
3. ~~Which listener?~~ 2235 (2026-12-03).
4. ~~The build container's output~~ The launcher's FIFO and `wait_launched` (committed).
5. ~~Inputs?~~ Already valid in the pod's farm; `prepare_build` moves nothing.
6. ~~A second store per container?~~ Shape A (committed).
7. Tests: `test_pod_tokens.py`, `test_pod_build.py` and `test_transfer_only.py`; UML
   `_check_runner_build` and the farm checks through the reverse route (the farm's input bytes from
   central's `build_pod_done` event); the client's log still in order.

## Measurements on sg1 (2026-12-03, fan-outs of 2000 one-second builds)

For scale only; throughput work waits for correctness.

- Fan-out 9: 385 s.
- Pod python part: p50 4.28 s. Of that, 1.64 s is on a CPU, 0.02 s is in a run queue, and the rest is
  blocked.
- nix-node per container: waiting for the store, p50 1.03 s; the mount, p50 1.23 s. Both are mostly
  Python `multiprocessing` spawn. A forkserver takes 6 ms per child against 36 ms for spawn, but that
  change is committed and not landed.
