# The sandbox: one build on this machine

A derivation is a build recipe, and it names a program to run. That program can do
anything: read your files, download something, or use a compiler that happens to
be installed. Then the result depends on the machine, and nobody else can repeat
it. The sandbox prevents this. The program sees the inputs that its derivation
names, an empty directory to work in, and almost nothing else. If the derivation
forgets an input, the build fails here, and not later on the machine of another
person.

This page follows one build in pynixd's own sandbox on Linux. It starts when
pynixd has chosen this machine, and ends when the outputs are valid in the store.
pynixd uses this sandbox for a **managed store**, a store that belongs to pynixd
alone. On a **relay**, the `nix-daemon` behind pynixd
builds, and its sandbox follows the same rules. [How pynixd works](index.md)
compares the two.

## The words

- **Store path**: one entry of the Nix store, such as
  `/nix/store/…-hello-2.12`. A path is **valid** when the store's database says
  that it is complete. Files alone do not make it valid.
- **Reference**: a store path that another one names, and therefore needs.
- **Closure**: a store path and everything that it needs, directly or not.
- **Derivation**: a build recipe. It names the program to run, its inputs, and
  its **outputs**, the store paths that it makes.
- **Build program**: the program that a derivation runs. It is often a shell with
  a script. Nix calls it the *builder*, and these pages use that word for a
  machine.
- **Namespace**: a Linux feature that gives a process its own view of one part of
  the system, such as its own list of files, network cards or processes. Containers
  use it too.
- **Build user**: an account that exists only to run builds and owns nothing.

## From the derivation to valid outputs

```{graphviz} sandbox.dot
```

Green is pynixd, purple is the build program, yellow is data on the disk, and red
is a failure. A dashed arrow is data that moves. The later steps can fail too.

### Before the build program runs

1. **pynixd reserves the outputs.** It locks their paths, so that two builds never
   write the same one. If the outputs are valid already, there is nothing to do.
   When pynixd runs as root and Nix's settings name build users, it also takes a
   free one. If all of them are busy, the build waits. On Linux, a user who has a
   running process is not free: another program on the machine may use the same
   account for a build of its own. When only such users are left, the build fails
   after a minute and names them.
2. **pynixd makes the list of what the build program may see.** That is the closure
   of the inputs, because an input does not work without the things that it needs.
   It makes two empty directories: one to work in, and one that becomes the root of
   the file system.
3. **A helper process moves into new namespaces.** pynixd starts it for this build,
   and at the end it turns into the build program. From here on, it has its own
   files, processes, users, host name and network. The network is empty: there is
   only the connection of the machine to itself. The build also gets the lowest
   priority, so that it does not slow down the machine.
4. **The helper shows the inputs and hides the rest.** It attaches each path from
   the list to the new root, at the same place, `/nix/store/…`. It adds the work
   directory as `/build`, a few devices such as `/dev/null`, and what the setting
   `sandbox-paths` names, usually `/bin/sh`. Then it changes to the new root. The
   home directories, `/usr` and the other store paths of the machine are not
   there.
5. **The helper gives up its rights.** It becomes user 1000 of the sandbox. On the
   machine, that is the build user, or pynixd's own user when there is none. It can
   no longer get more rights, and it cannot make a file that gives rights to others.

### While it runs

6. **The build program runs**, with the environment that the derivation gives and
   nothing from your shell. Its stack has the size that is normal on the machine,
   also when pynixd itself uses a larger one. What it prints goes to the clients that wait and to the
   build log. pynixd stops it when it passes one of Nix's limits: `timeout`,
   `max-silent-time` or `max-build-log-size`. It also stops it when no client waits
   any more.

### After it ends

7. **pynixd reads the outputs.** Each output must exist. pynixd gives every file
   the same date and simple permissions, because these would differ between two
   builds. Then it searches the bytes of each output for the inputs, by the hash in
   the name of each store path. A hash that it finds is a reference. So nobody
   writes down what a package needs at run time: pynixd finds it.
8. **pynixd moves the outputs to the store directory.** They have their final
   names now, but the store does not count them yet.
9. **pynixd signs them and checks the rules of the derivation.** With its key, if it
   has one, it says "I built this". A derivation can also have rules, such as "the
   output must not refer to the compiler".
10. **pynixd writes the outputs in the database.** This is the moment when they
    become valid. A crash before it leaves files that do not count.

Then pynixd deletes both directories, and frees the locks and the build user.

## Builds that may use the network

A download needs the network. The derivation of a download says in advance which
hash the result must have. This is a **fixed-output** derivation. pynixd lets it
use the network of the machine, and in step 7 compares the result with the
promised hash. The build program can talk to any server, but only one result
passes.

An **impure** derivation gets the network without a promise. It is an experimental
feature of Nix, and its outputs are built again each time.

## Outputs with a name from their content

The name of a normal output comes from the derivation, so pynixd knows it before
the build. A **content-addressed** derivation is different: its outputs get their
names from their content. The build uses a temporary name. In step 7, pynixd
computes the real name, and writes it into the files in place of the temporary
one. Such a build has no network, like a normal one.

## When a build fails

| What is wrong | What you see |
| --- | --- |
| The build program stops with an error | The error, and the last lines of the log. |
| A program or a file is missing in the sandbox | An error from the build program, such as `command not found`. Add the input to the derivation. In Nixpkgs, a program goes in `nativeBuildInputs`. |
| The build takes too long, or prints nothing for too long | `timed out`, with the limit. |
| A download has another hash | `hash mismatch`, with the promised hash and the real one. |
| The build program made no output | `failed to produce output path`. |
| An output breaks a rule of the derivation | `is not allowed to refer to the following paths`, with the list. |
| The memory of the build runs out | pynixd tells you, and builds again with half the processor cores, until one is left. It can do this only when it may make a cgroup, a Linux group that counts the memory of a build. Without one, the build fails. |

What stays on the machine after a failure:

- **The log.** Read it with `nix log`. When pynixd refuses a build before
  step 6, there is no log.
- **The work directory, with `--keep-failed`.** `nix` prints a line with its place.
  `nix log` does not show that line. When another machine builds, the directory is on
  that machine. Where no client can read it, such as in a pod, set
  `ranking.keep_failed_on_builders = false`: the directory goes, and pynixd tells the client.
- **A download with the wrong hash**, under the name that fits its real content.
  When you correct the hash, pynixd has the file already.
- **Perhaps the files of an output that broke a rule.** They are valid only when
  their name comes from their content. Otherwise the next build of the same
  derivation deletes them, or the garbage collector does.

## Other places for a build

Steps 1, 2 and 7 to 10 stay almost the same everywhere. Steps 3 to 5 differ: they
are what keeps the build program in.

- **No sandbox**: with the Nix setting `sandbox = false`, the build program is a
  normal process that sees the machine. A store in another place than `/` always
  uses the sandbox. [Only in the sandbox](#only-in-the-sandbox) turns this off for
  every client.
- **macOS** has no namespaces. The kernel gets a list of the files that the build
  program may use.
- **A small virtual machine** can hold the build, with a kernel of its own. This is
  an option for Linux and for macOS.
- **In a Kubernetes pod**, a container of the pod can be the sandbox. See
  [Build pods](../design/build-pod-isolation.md).

## Only in the sandbox

Nix trusts some clients as much as the administrator. Such a client may turn the
sandbox off for its own builds, or show them more of the machine. When that is too
much, set `enforce_sandbox` on the store. Then the rule holds for every client:

- **pynixd reads only harmless settings from a client**: the number of cores and
  jobs, the time and log limits, `keep-going`, `keep-failed`, `fallback` and
  `substitute`. It ignores all others for a build here, and warns the client about
  one that would change the build, such as `sandbox`, `sandbox-paths` or
  `post-build-hook`.
- **pynixd refuses a build that would leave the sandbox**: a derivation with
  `__noChroot`, or an external builder. It refuses `__noChroot` before it chooses a
  machine, so no builder gets the derivation, not even one that you configured
  without the setting. An output that is already in the store needs no build, and
  stays available.
- **pynixd refuses each machine that a client names in `builders`.** An address can
  lead back to this machine, and the client chooses the program that runs there.
  A client can still name your provisioning pools, or say that no other machine
  may build.
- **Each machine of a provisioning pool takes the rule too.** pynixd sends it with the
  join ticket. A machine that does not confirm the rule when it joins gets no build,
  and pynixd ends it.
- **The store does not start when its own Nix settings say the opposite**, with
  `sandbox = false`, `sandbox = relaxed` or `external-builders`.
- **A build fails when the machine cannot make the sandbox.** This is so without
  the setting too.

A [pool for tests that cannot run in the sandbox](../guides/cloud-builders.md#run-tests-that-cannot-run-in-the-sandbox)
is the opposite of this setting, so pynixd does not start with both.

What the administrator sets stays: `sandbox-paths`, the hooks and the derivation
plugins. A plugin can give a build the network, so name only plugins that you want.
A relay does not take the setting, because the `nix-daemon` behind it builds.

In a container, the kernel can refuse the sandbox a `/proc` of its own. A build then sees the processes of the
container. With `require_own_proc` on the store, pynixd refuses such a build, and the store does not start there.

The promise is about builds, and not about all that a trusted client may do. Such a
client still names its own substituters, and a `secret-key-files` that pynixd reads
to sign a path. Make a client trusted only when you would trust it with the machine.

[The builder](../design/builder.md) has the details of each, and what pynixd takes
from Nix's own sandbox. [One build, from the queue to its
outputs](build-derivation.md) shows how pynixd chose this machine.

## Where in the code

The `builder` directory is `pynixd-store/src/pynixd_store/builder`.

| Step | File | Definition |
| --- | --- | --- |
| 1 to 10, in order | `builder/local.py` | `build` |
| The call, the memory retry, the hook after a build | `pynixd/store/sandbox_builder.py` | `SandboxBuilder.build_here` |
| 1: the build user | `builder/users.py` | `acquire`, `acquire_auto`, `has_processes` |
| 2: the directories, and what to show | `builder/local.py` | `_prepare`, `_binds` |
| 2: the environment | `builder/env.py` | `build_env` |
| 3: the namespaces | `builder/child.py` | `run` |
| 4: the new root | `builder/child.py` | `_enter_chroot` |
| 5: fewer rights, then the build program | `builder/child.py` | `_run_child`, `_filter_syscalls` |
| 6: the log and the limits | `builder/local.py` | `_run` |
| 7: the outputs | `builder/outputs.py` | `collect_outputs` |
| 7: the references | `builder/refscan.py` | `scan_for_references` |
| 8: the move | `builder/outputs.py` | `place_outputs` |
| 9: the rules | `builder/outputs.py` | `check_outputs` |
| 10: valid | `pynixd-store/src/pynixd_store/engine.py` | `StoreEngine.register_valid_paths` |
| The network files of a download | `builder/local.py` | `_network_files` |
| Other places | `builder/site.py` | `choose_site` |
| Only in the sandbox: a client's settings | `pynixd/store/sandbox_builder.py` | `build_settings` |
| Only in the sandbox: the refusal before a machine is chosen | `pynixd/goals/engine.py` | `GoalEngine.sandbox_refusal` |
| Only in the sandbox: the refusals of a build here | `builder/local.py` | `_enforcement_refusal` |
| macOS | `builder/darwin.py` | `profile` |
