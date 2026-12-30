# Name the saved tree of a build

Status (2026-12-30): a proposal, no code. Reviewed once. nixidae/nixidae#2463, nixidae/nixidae#2456, nixidae/nixidae#2465.

The plugin [`impure-cache`](impure-cache.md) gives a build the tree that the last build left, and
[a bucket](cache-in-a-bucket.md) keeps it between machines. Today all builds of one `impureCacheKey` share one tree.
This page lets a client or a rule say, for one command, from which tree a build starts and where its tree goes.

## Wanted

By the maintainer, 2026-12-30:

- Start from the tree of `main` and save as the tree of a branch.
- Build without the saved tree.
- Rules can read the options that the client sent.
- Without an option, all stays as it is: the build starts from the shared tree and saves to it.
- Old trees go away.

## What exists

| Part | Where | Use here |
| --- | --- | --- |
| One tree and one lock for each key | `impure_cache.py`: `<cache_root>/<key>/tree`, `<key>.lock` | becomes one for each key and name |
| Restore and save, the head, the generations | `tree_bucket.py` | the same, at a place that has the name in it |
| What a build must get from its builder | `Terms`, `BuildWithTerms` ([terms](build-terms.md)) | carries the names to the machine |
| pynixd's own options, for trusted clients only | `PynixdOption`, `command_options.accept` | one more option. It works through the local daemon, `ssh-ng` with huggorm's Nix, and the SSH command of a stock Nix |
| Deletion by age | a rule of the bucket: 14 days after the write of each object | stays |

There is no way today to skip the tree, except to repeat the host's rule without the plugin.

## Design

```console
$ pynix build --file . --attr engine --option pynixd-tree '{ "to": "phone" }'
```

```nix
# a rule
{ sandbox = { plugins = [ "impure-cache" ]; tree.to = "phone"; }; }
```

Two fields, and both can be left out:

- **`to`**: the name to save as. Without it, `main`, the shared tree.
- **`from`**: the name to start from. `null` is an empty start. Without it, the build starts from the tree of `to`, and when there is none, from `main`.

| Option | Starts from | Saves as |
| --- | --- | --- |
| none | `main` | `main` |
| `{ "to": "phone" }` | `phone`. When there is none, `main` | `phone` |
| `{ "to": "phone", "from": "main" }` | `main`, each time | `phone` |
| `{ "to": "clean", "from": null }` | empty | `clean`: a clean build, and `main` stays as it is |
| `{ "from": null }` | empty | `main`: replaces a tree that is suspect |

Nothing says "save nothing": a spare name does the same for about $0.07, and needs no code.

**A name goes beside the key, and not in its place.** The key is a hash of the prepared source and the tools. A name picks one of several trees with that
key. So a tree never meets other tools than those that made it. A new Chromium version has a new key, and all names start empty there.
[The terms](build-terms.md#findings) refused a key from a rule for this reason, and that stays.

**A name** has 1 to 64 letters, digits, `.`, `_` and `-`, and starts with a letter or a digit. `/` is refused, so `feature/x` needs another spelling. The
builder checks the name again.

### The first full build is kept for all

When neither `to` nor `main` has a tree, the build starts empty: about 15 minutes more on 192 cores. If each client names its own tree, nobody saves `main`, and each
name pays that once for each Chromium version. So such a build saves its tree as `main`, *in place of* `to`. The next build of `phone` finds no `phone` and starts from
`main`, which is the same tree. From then on it saves `phone`.

- Only when the bucket said that both are not there. A bucket that failed to answer is no such answer.
- The build looks at `main` again right before it saves. When another build has saved one in the meantime, this one saves as `to`.
- Not for a build with `from`: it says itself what it wants.

The same rule repairs a `main` that died of age because builds only read it.

### Who says it

The rules of the host, then the rule of the client, then the option. For each of the two fields the last one that names it counts, and the defaults come after all of
them. So `{ "from": null }` typed under a rule with `to = "phone"` renews `phone`, and not `main`.

This is another order than for [limits](rules.md#limits), where a rule wins over the options, as pynixd cannot tell a typed option from a line in `nix.conf`. A `pynixd-tree`
in `nix.conf` counts too, but nobody has one by accident.

- The option needs no rule. It counts for each build of the command that gets `impure-cache`, by a rule or by its derivation. When no build does, the client reads that. So it is
  applied after the ruling, also for a request without any rule (`_ask_for_a_route` returns early there today).
- Trusted clients only, as for each `pynixd-` option.
- Text that is no such JSON, and a name that is refused, fail the build before its inputs.
- **Nix's own `--builders ssh-ng://`** sends single builds (`BuildDerivation`), for which pynixd asks no rule and reads no option. The client gets a warning there.

### On the machine

`Terms` gets the field `tree`, only when somebody named one, and `Terms.words` names it, so that each message does. It needs a feature of its own, `pynixd-tree-names`, one of
`TERM_FEATURES`. A builder that cannot do it is no candidate. Whether anybody can is asked beside `plugins_for_rules`, before the inputs.

- **A directory and a lock for each name**: `<cache_root>/<key>@<name>/tree`. No key has an `@`. `main` keeps `<cache_root>/<key>`. A build holds the lock of `to` alone.
  So two builds with one key and two names run side by side, which they cannot today.
- **A start from another name reads the bucket**, and not the directory of that name here: another build can be changing it. This costs a restore of about 6 seconds, also
  on a machine that has the tree.
- **In the bucket**: `trees/<system>/<key>/named/<name>/`, with a head and generations like those of `main`, which keeps its place. The rule for the age is about `trees/`, so it counts there too.
- **The pause after a failure** is for a key and a name.

**Where a build starts**, in this order. "Here" is the directory of `to` on this machine.

1. This build ran out of memory and starts again with fewer cores: the tree that is here, whatever `from` says. The loop in `sandbox_builder.py` tells the plugin so.
2. `from = null`: empty. The mark names the generation of `to` that the bucket has now. So after a failure the next build of the name goes on with this tree, and does not get the suspect one back.
3. `from` names a tree: that one, from the bucket.
4. No `from`: the bucket's head of `to`. The tree here counts when its mark says so, as today: the same generation, or a pass that is not saved.
5. No head of `to`: the head of `main`. The tree here counts when its mark has the generation of `main`: a failed first build of a name goes on.
6. No head at all: the tree here, whole or not, or an empty one. That is today's rule.

**When the bucket fails**, nothing that is here goes away: a tree is put aside only when its replacement is complete. The build takes the tree here when it has a mark, then `main`,
then an empty one. With `from`, it takes no other tree than the named one: it starts empty, and the log says so.

**The disk.** A name takes 17 GB or more, and a rented machine has no collector. When a restore lacks room, it first deletes trees of other names whose lock is free and that
the bucket has. `caches()` and `delete_cache()` learn the new names, for the machines that have a collector.

**Only with a bucket.** A store that keeps its trees on its own disk does not offer the feature. The build then fails before its inputs, and says that the pool has no bucket. No
machine starts. An empty start would be possible there, and a copy from another name costs 17 GB in a million files. The pools with a volume are the ones that go away, so
they get neither.

### Old trees

**The bucket's rule by age is enough. No code.**

Read from the trial pool's bucket, 2026-12-30: a tree is 3.1 GB packed with the new recipe, 5.8 GB with the old one, and the bucket holds two generations of
each. So one name is 6.2 GB. At $0.023 for a GB and month that is $0.14 a month, or $0.07 for a name that is saved once and goes after 14 days. A hundred names in use cost $14 a month.

A name that nobody saves for 12 days counts as none, and after 14 days its objects are gone. That is an end by last *save*. A tree that is only read goes too,
and the next build fills it again. One key had 110 packs and no head, 2.9 GB: a save that did not end. The rule takes these as well.

| Other ways | | |
| --- | --- | --- |
| A limit on the sum, or on the number of names | refused | somebody must own a list of all trees and delete while others save. It would save a few dollars |
| An end by last read | refused | S3 has no such rule. Each restore would write all packs again |
| A small layer for each branch | on the bench | saves the same few dollars, and each restore has two parts |

### What a rule can read

`client.options`: the `pynixd-` options that the client sent on this connection, by name, as text. The text of a rule (`pynixd-rule`, `pynixd-route`) is not among them. A host's
rule can use them to choose a place or a plugin, or to refuse. It cannot overrule `pynixd-tree`, which comes last.

| | | |
| --- | --- | --- |
| **`pynixd-` options only** | recommended | each has a known name, and a wrong one gets a warning. The client sent it on purpose |
| All options, those of Nix too | possible | a client sends its whole `nix.conf`, access tokens too, and nothing marks what was typed. A rule that fails can print them |
| Free names, `pynixd-x-…` | later | a rule could define its own option. pynixd could not warn about a wrong name |

`ClientFacts` says today that pynixd checked each fact itself. This one is what the client says. Its text will say so.

## What does not change

- **The path of the output.** Neither the option nor the name is in it. What a build writes can depend on the tree, as today.
- **A valid output is not built.** When the store or a cache has it, no tree is read or saved, whatever the option says. `--rebuild` does not help: a check runs on this host only,
  and not on a pool. So a clean build of an output that is there needs a change of the derivation, or a store without the output. This page does not solve that.
- **Two builds that save as one name.** On one machine the lock makes them take turns. On two machines the last save counts. ninja compares the tree with the sources each time.
- **A second client that joins a running build.** The first one's names count. The other one reads that its own do not, and nothing is saved under its name.

## Trust

A trusted client can already change the shared tree with any build. With a name it can also choose which one. No wall goes away, as names are no permission: each trusted client
can start from and save as each name. [Trust](../trust.md) says so in the same commit.

## Waits

| Who waits, for what | What ends it | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- |
| A build, for the lock of its name | the other build of this name ends | the lock is free | as today for a key | as today |
| A build, for the heads of `to` and `main` | the answers | [as above](#on-the-machine), "when the bucket fails" | 120 s for the whole restore, as today | the workers end |
| A build, for room on the disk | the other trees are deleted | the restore fails for lack of room, as today | inside the same 120 s | the rest waits for the next build |

## Upgrade

- Without the option, nothing new is on the wire, and no place of a tree moves.
- An older pynixd in front warns about the unknown setting `pynixd-tree` and builds with the shared tree. It then saves there too.
- A hand-over to an older pynixd: it drops the option, and tells only its log. Later builds of that session use `main`.
- A pool whose machines have an older installer: pynixd expects the feature from the settings, and the machine does not have it. After two machines the build fails with the reason. So update the installer first.
- The way back: an older pynixd ignores the named trees, and the bucket's rule deletes them. On a machine with a kept disk they stay: delete `<key>@*` by hand.

## Tests

| What | How it fails without the change |
| --- | --- |
| Each row of the table of options, with and without the trees that it names | another start, or another place |
| Each of the six places to start, and each with a bucket that gives 503 | a full build beside a good tree |
| Out of memory at the last step, for each option | the half tree is gone |
| Two names on one machine, one after the other and at the same time | one tree with the content of the other, or a build that waits |
| `main` before and after a build with `to = "phone"` | its head changed |
| The first build of a name; another build saves `main` while it runs | `main` is missing; `main` is overwritten |
| A failed build with a name, then a second one; both also with `from = null` | the work is lost; the bad tree comes back |
| A rule that names `to` and an option that names `from` | `main` is replaced |
| A request without any rule, for a derivation that requires the plugin | the option does nothing |
| A disk with room for one tree, and three names | an empty start |
| No bucket; an old installer; an older pynixd in front; Nix's `--builders` | a build with the wrong tree and no word |
| Two clients with two names for one derivation | a client that believes its tree is saved |
| Names: empty, 65 characters, `..`, `/`, `@`, not a string | a path outside the tree |
| An untrusted client | the option counts |

## Steps

1. `Terms.tree`, the feature, and names on the machine and in the bucket.
2. The option `pynixd-tree`, and `sandbox.tree` in a rule's answer.
3. `client.options` for rules.
4. Live on the trial pool: two names that take turns, against the same two edits on one tree.

**The gain is not measured.** Two agents that take turns on one tree compile their difference again at each turn. For two small edits that is seconds. For an edit of a central
header it can be most of the build. Step 4 says how much names are worth, and whether agents should name a tree by default.

## Findings

The first review, for faults and for a simpler design, on 2026-12-30. Its evidence is from the code.

| Finding | Answer | Reason |
| --- | --- | --- |
| A build that runs out of memory starts again in the same call, and would lose its tree each time | accepted | place 1 |
| An option that replaces a rule's answer as a whole falls back to `main` and overwrites it | accepted | each field by itself |
| A first tree saved twice can overwrite a newer `main`, and breaks the mark | accepted | one save, and a second look at `main` |
| "The tree that is here" was not defined: a first build of a name would start empty, and a renewed tree would lose to the suspect one | accepted | the six places |
| A failed answer of the bucket gave an empty start beside a good tree | accepted | true: today such a build keeps its tree |
| Nothing deletes a named tree on a rented machine | accepted | a restore makes room |
| `--builders` of Nix and a request without rules never read the option | accepted | a warning, and a place after the ruling |
| `--rebuild` uses no pool | accepted | the page claimed the opposite |
| An empty start would work without a bucket | not built | above |
| "Save nothing" needs a directory of its own, a rule for the collector, and leaves a lock file each time | accepted | dropped; a spare name does it |
| A list for `from` | accepted | one name is enough |
| The typed option lost to the client's rule | accepted | the option is last |

## Open

For the maintainer:

- The option's name. The wish said `cache-key`. A client only sends names with `pynixd-`, and the value is no key, so this page says `pynixd-tree`.
- `{ "seed": "main", "to": "phone" }` in the wish. That is `{ "from": "main", "to": "phone" }` here, and it starts from `main` each time. `{ "to": "phone" }` starts from `main` once and then goes on with `phone`.
- What a rule can read: [above](#what-a-rule-can-read).
