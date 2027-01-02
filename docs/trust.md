# What pynixd trusts

pynixd normally runs as root, like nix-daemon. This page says whom it trusts, where the walls are, and why some things that look like
holes are none. Read it before you give a key to somebody, and before you report a finding.

## Two kinds of clients

pynixd takes Nix's two roles, and Nix's meaning of them:

| Client | Role |
| --- | --- |
| a user in `trusted-users` of `nix.conf`, on the Unix socket | trusted |
| a key in `ssh_admin_keys`, over SSH | trusted |
| the controller that a [reverse builder](guides/reverse-builder.md) dials | trusted by that builder |
| every other user in `allowed-users`, a key in `ssh_user_keys`, and a key that a plugin names | not trusted |
| a build that talks to pynixd from inside its sandbox (`recursive-nix`) | not trusted |

**A trusted client can become root.** That is Nix's own rule, and its manual says so for `trusted-users`. A trusted client can turn
the sandbox off, name a program that runs after a build, and add paths that nobody signed. pynixd adds nothing to this power, and does
not try to take it away. The one exception is a store with `enforce_sandbox`: there, no client gets a build out of the sandbox, trusted or not.

**An untrusted client is an attacker**, as far as pynixd is concerned. It must not get root, change what other users build, add a path without
a trusted signature, or change a setting outside the list that Nix allows. `pynixd/trust.py` and the handlers hold these rules.

## Three walls

1. **Between an untrusted client and the daemon.** Each option and operation passes the check of the role. pynixd drops what the client may not set,
   with Nix's warning.
2. **Between a build and the machine.** This is the sandbox.
3. **Between other users of the machine and what pynixd runs.** Only root, or the user that pynixd runs as, may be able to change it.

There is no wall between a trusted client and the daemon, except the one of `enforce_sandbox`.

## Files that pynixd runs

The unit of pynixd names its settings, and the settings name other files. Whoever can change one of these is root already, or becomes it. So all of
them must belong to root, or to the user that pynixd runs as, and nobody else may be able to write them.

| File | pynixd checks who can change it |
| --- | --- |
| a rule in `rules.files` | yes: does not start, and refuses a hand-over |
| a path in the options of `rules.plugin`, such as `lib` | yes, the path itself. Not each file below a directory |
| a Python file in `plugins` | yes: leaves it out and logs `plugin_refused` |
| a directory in `paths` of an `extra` plugin, which a build gets in its sandbox | yes, the path itself: fails the build. Not what is in it |
| the settings file, pynixd's own code, a plugin module on its Python path, and the programs that `nix.conf` names | no. The unit or `nix.conf` names them, and only root changes these |

The check looks at each directory and each link on the way (`pynixd/trusted_file.py`; [the rules](design/rules.md#rules-of-the-host)). It protects against
a mistake of the administrator, such as a rule in a home directory. It is no wall against root.

## Rules

A [rule](guides/build-routes.md) is Nix code that pynixd evaluates in its own process.

| Where the rule comes from | What makes it safe |
| --- | --- |
| a file of the host | the check above |
| the text in the option `pynixd-rule` | the role. Only a trusted client can set the option; pynixd drops it from every other one |

**The text of a client gets no check of a file**, because there is no file: the client reads its own file and sends the text. The command
`--option pynixd-rule "$(cat rule.nix)"` works with any file that the user can read, and that is right.

**A rule names builders of the settings only.** It cannot send a build to a machine that another client brought with `--builders`, nor
to a machine of a pool by its own name. This is no wall against a trusted client, who can name any machine with `--builders`. It
keeps one client's build off another one's machine by mistake.

The evaluation is pure and restricted: no file but nixpkgs' `lib`, no environment, no network and no build. This prevents mistakes. It is not a wall:
the evaluator is C++ in pynixd's process, and a rule can use up the memory and so end pynixd. The maintainer accepted this for
trusted clients on 2026-12-28, since they can do more than that already. With `enforce_sandbox` they cannot. So when you use that setting against your
trusted clients, set no `rules.plugin`: the evaluator would be the weaker wall.

An untrusted client meets no rule: pynixd asks none for its builds. When it wants a build that a rule sends to a rented machine, the build may run on this
machine instead. A rule says where a build goes, and is no way to lock something.

## By design, and not a finding

Each of these is a decision with its reason. A report about one needs something that this page does not say.

- *A trusted client runs code in pynixd, or as root.* See above. The same is true for nix-daemon.
- *pynixd evaluates Nix code from an option.* From trusted clients only.
- *The text of `pynixd-rule` is not checked for owner and mode.* It is no file.
- *A rule can end pynixd with an endless list.* Trusted clients only. systemd starts pynixd again.
- *`pynixd-host-rules` leaves the rules of the host out, or asks them although `rules.enabled` is `false`.* Trusted clients only. A rule is no lock.
- *A rule changes the cores and the time limits of a build.* A trusted client can do that with Nix's own options, and on this machine an untrusted one too.
- *The operation `BuildWithTerms` builds with terms that the derivation does not name* ([the terms of a build](design/build-terms.md)). pynixd names it to
  administrators only, and its handler closes the session of every other client before it reads the request.
- *A rule gives a build a plugin that its derivation does not require* (`sandbox.plugins`), such as a directory that outlives the build, or a directory of the machine (the kind `extra`). Rules count for trusted clients only, and such a
  client can use each plugin of the store already, with a derivation that requires it. An untrusted client can require no plugin of the store, and none of the kind `extra` anywhere. The settings say which plugins exist, also with `enforce_sandbox`. 
- *pynixd signs and pushes the output of such a build, and its path does not name the plugin.* Decided by the maintainer: it is a build of a trusted client, who can put any content at any path already. A host that
  wants another answer sets `rules.sign_plugin_outputs = false`: no signature, no hook, and a row `unvouched` in the store database ([Outputs](design/build-terms.md#outputs)).
- *An untrusted client can get such an output, when it wants the same path.* Every user of a store shares its paths, and each trusted client can put any content at any path. With
  `rules.sign_plugin_outputs = false` the missing signature stops it at the edge of the machine: another machine that asks for signatures does not take it.
- *A rule reads who the client is.* It gets the user that the kernel named, or the fingerprint of the SSH key that logged in. The user name of SSH is
  what the client says, so a rule does not get it.
- *pynixd imports a Python module that its settings name.* Whoever writes the settings is root.
- *`check-settings` does not check owners.* It runs in a build, where every file has another owner. The start and the hand-over check them.
- *In the store, the owner of pynixd's own code counts as an owner of a rule.* In a container that has the store of its host, root's files show as `nobody`'s.
  pynixd's code comes from the same store, so that owner controls pynixd already.
- *A client can read what the role of a rented machine can read* (`instance_profile`). pynixd there signs a `builtin:fetchurl` of an `s3://`
  address with the credentials of the role. A build itself cannot ask for them: only root reaches the metadata service. So such a role gets one prefix
  of one bucket, and nothing that a client may not read. A bucket that the plugin `impure-cache` keeps its trees in is closed to such a download.
- *Each machine with the bucket of a pool can write each tree in it* (`bucket` of `impure-cache`). A machine that somebody took over can leave a bad tree, and later builds of the pool
  use it. That is so with a store volume too. The trees are for trusted clients, and only the machines of the pool read them. A rule can name a tree (`sandbox.tree`). A name is no
  permission: each trusted client can start from each tree and replace it, as it can with the shared one. A pack is unpacked in a namespace
  that has nothing but the tree, so it changes no other file. It can fill the disk or the memory of a machine of the pool, whose builds then fail ([the design](design/cache-in-a-bucket.md)).
- *Each machine with the bucket of a pool can write each large result in it* (`bucket.publish_from`). The other machines of the pool take these paths without a
  signature, for any client's build: a key on each machine would prove nothing about a machine that somebody took over. The controller takes such a path from a
  machine of the pool as the result of a build, as it does today, and does not read the bucket. What a plugin of a rule made without a signature does not go there from
  the machine that made it. A machine that got such a path as an input does not know that.
- *With `bucket.inputs_from`, an input of one client's build can go to any client of the pool.* It stays in the bucket for as long as the rule of the bucket says, and each
  later machine of the pool can take it for any client. So the option is for a pool whose clients may see each other's inputs. A machine writes only an input that has
  a signature or a content address. It does not have the key of the controller, so it sees that a signature is there, and not that it is right.
- *With `bucket.catalog`, each machine of each pool on the store can write and delete all of it* (`docs/design/shared-pool-store.md`). A machine that somebody took over
  can put in any path, and drop the tables. The others take these paths without a signature, for any client's build, as with `results/`. They ask the public caches first,
  so a bad copy of a public path is taken only where no public cache answers. Do not share a store between pools whose machines may not trust each other.
  A machine puts in only what it built itself, what has a signature or a content address, and what the pool has with the same contents. It sees that a signature is there, and not
  that it is right. The role of the machines gets one more right, to log in to that database as one user. A build cannot get the credentials of the role.
- *`pynixd sign-build-trace --unproven` signs an entry that nothing proves.* An entry of the build trace says which output a derivation has. The signature of the output
  says that this store answers for the output, and not which derivation made it. Without the option, the command signs only an entry whose derivation names the output itself.
  With it, whoever starts the command vouches for the rest. So only an administrator can start it, and pynixd never does it by itself. After `nix store sign --all`, or with
  `sign_added_paths`, each output may have the signature, and `--unproven` then leaves almost nothing out.
- *The binary cache over HTTP needs no login to read, by default.* The contents of a store are no secret. An upload needs a login.

## What is a finding

- An untrusted client, or a build in the sandbox, that gets past one of the walls.
- An option or operation that a trusted client needs a role for, and an untrusted one can use.
- A user of the machine who is neither root nor pynixd's user, and who can change what pynixd runs although the check passed.
- With `enforce_sandbox`: any client that gets a build out of the sandbox.
- A secret in a log, in an error for a client or in a store path.

Report it in private: [how](https://github.com/nixidae/nixidae/security/policy). Say which of the roles above the attacker has at the start.
