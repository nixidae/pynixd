# Name the saved tree of a build

Status (2026-12-31): built, live and measured. The design was reviewed twice. nixidae/nixidae#2463, nixidae/nixidae#2456, nixidae/nixidae#2465.

The plugin [`impure-cache`](impure-cache.md) gives a build the tree that the last build left, and
[a bucket](cache-in-a-bucket.md) keeps it between machines. Today all builds of one `impureCacheKey` share one tree.
This page lets a rule say from which tree a build starts and where its tree goes. And it lets the rule of one command build on what the host's rules found out, so that it stays short.

## Wanted

By the maintainer, 2026-12-30:

- Start from the tree of `main` and save as the tree of a branch.
- Build without the saved tree.
- The large match is in the settings, and a command adds only what is special about its branch. The host's rules run first and mark a derivation, and the rule of the
  command uses the marks.
- Without anything on the command, all stays as it is: the build starts from the shared tree and saves to it.
- Old trees go away.

## What exists

| Part | Where | Use here |
| --- | --- | --- |
| One tree and one lock for each key | `impure_cache.py`: `<cache_root>/<key>/tree`, `<key>.lock` | becomes one for each key and name |
| Restore and save, the head, the generations | `tree_bucket.py` | the same, at a place that has the name in it |
| What a build must get from its builder | `Terms`, `BuildWithTerms` ([terms](build-terms.md)) | carries the names to the machine |
| The rules of the host, then the rule of the client, one after the other for each derivation | `GoalEngine.planned_route`, `pynixd-rule` | each one also gets the labels of those before it |
| Deletion by age | a rule of the bucket: 14 days after the write of each object | stays |

There is no way today to skip the tree, except to repeat the host's rule without the plugin.

## Design

```nix
# a rule of the host: the large match, once
{ drv, lib }:
lib.optionalAttrs (drv.pname == "domicile-engine-build" && lib.elem "impureCacheKey" drv.attrs) {
  pool.name = "aws-arm-big";
  sandbox.plugins = [ "impure-cache" ];
  labels.engine = true;
}
```

```console
$ pynix build --file . --attr engine --option pynixd-rule '{ labels, ... }: if labels ? engine then { sandbox.tree.to = "phone"; } else { }'
```

### Labels

`labels` is a new key of a rule's answer, and a new argument of a rule.

- **A label is a name with any JSON value.** pynixd reads none of them. They are for the rules that come after, and they go nowhere else: not to the builder, and not into the derivation, so no path changes.
- **A rule gets the labels of all rules before it**, for the same derivation: the files of the host in their order, then the client's rule. Two that set the same name: the later one counts.
- **It is an argument of its own**, and not a part of `drv`. `drv` stays what the derivation says.
- **`labels ? engine`** asks whether a label is there. A plain `labels.engine` fails for each other derivation, as in all of Nix.
- With `--option pynixd-host-rules false` there are none.
- A misspelled label matches nothing. The client then reads `'pynixd-rule' says nothing about any of 57 builds`, as today.

This serves each answer of a rule, not trees alone. A command can say `if labels ? engine then { limits.cores = 64; }`, and it does not repeat how to find the engine.

### The tree

Three fields, and each can be left out:

- **`to`**: the name of the tree. The build starts from it and saves to it. Without it, `main`, the shared tree.
- **`seed`**: the name to start from while `to` has no tree yet. Without it, `main`. When the seed has none either, it is `main` too.
- **`empty`**: `true` starts from nothing.

| `sandbox.tree` | Starts from | Saves as |
| --- | --- | --- |
| none | `main` | `main` |
| `{ seed = "main"; to = "phone"; }`, or `{ to = "phone"; }` | `phone`. The first time, `main` | `phone` |
| `{ to = "clean"; empty = true; }` | empty | `clean`: a clean build, and `main` stays as it is |
| `{ empty = true; }` | empty | `main`: replaces a tree that is suspect |

To start a branch from `main` again, use a new name. To save nothing, use a spare name: it costs about $0.07.

**A name goes beside the key, and not in its place.** The key is a hash of the prepared source and the tools. A name picks one of several trees with that
key. So a tree never meets other tools than those that made it. A new Chromium version has a new key, and all names start empty there.
[The terms](build-terms.md#findings) refused a key from a rule for this reason, and that stays.

**A name** has 1 to 64 letters, digits, `.`, `_` and `-`, and starts with a letter or a digit. `/` is refused, so `feature/x` needs another spelling. The
builder checks the name again.

### The first full build is kept for all

When no name has a tree, the build starts empty: about 15 minutes more on 192 cores. If each client names its own tree, nobody saves `main`, and each
name pays that once for each Chromium version. So such a build saves its tree as `main`, *in place of* `to`. The next build of `phone` finds no `phone` and starts from
`main`. From then on it saves `phone`.

- The build asks as it saves, before it packs, and not as it starts: whether `to`, `seed` or `main` has a tree now. When one has, or the bucket does not answer, it saves as `to`. So does a build with `empty`.
- Two first builds that end at the same time can both save as `main`. The last one counts. Both trees are whole, so nothing is wrong, and one of them compiles its own changes again.

The same rule repairs a `main` that died of age because builds only read it.

### Who says it

The rules of the host, then the rule of the client. For each of the three fields the last one that names it counts, and the defaults come after all of them. So a client's
`{ sandbox.tree.empty = true; }` after a host's `to = "phone"` renews `phone`, and not `main`.

- Trusted clients only, as for each rule.
- A tree for a build that gets no `impure-cache`, by a rule or by its derivation, fails the build before its inputs. So does a name that is refused.
- What comes out as `main`, `main` and not empty is the same as nothing, and nothing goes on the wire.
- The plan and the dry run name the tree: `'pynixd-rule' uses the tree 'phone' for 1 of 57 builds`.

### On the machine

`Terms` gets the field `tree`, only when somebody named one, and `Terms.words` names it, so that each message does. It needs a feature of its own, `pynixd-tree-names`, one of
`TERM_FEATURES`. A builder that cannot do it is no candidate. Whether anybody can is asked beside `plugins_for_rules`, before the inputs.

- **A directory and a lock for each name**: `<cache_root>/<key>@<name>/tree`. No key has an `@`. `main` keeps `<cache_root>/<key>`. A build holds the lock of `to` alone.
  So two builds with one key and two names run side by side, which they cannot today.
- **A start from another name reads the bucket**, and not the directory of that name here: another build can be changing it. This costs a restore of about 6 seconds, also
  on a machine that has the tree.
- **In the bucket**: `trees/<system>/<key>/named/<name>/`, with a head and generations like those of `main`, which keeps its place. The rule for the age is about `trees/`, so it counts there too.
- **The pause after a failure** is for the name that failed, for a restore and a save each. The pause of a save that went to `main` in place of `to` is that of `to`.

**Which tree a build gets.** "Here" is the directory of `to` on this machine. The mark beside a tree, `tree.json`, has the field `generation`: what the bucket had for `to` when
this tree was put here, or none. In this order:

1. `empty`: nothing. It needs no bucket, so no pause and no fault changes it.
2. The tree here, when a build passed in it that is not saved. This needs no bucket either. Or when `generation` is still what the bucket has for `to`. So a failed build goes on with its own tree, also when `main` moved.
3. The tree of `to` from the bucket, then that of `seed`, then `main`.
4. The tree here all the same. It was started from nothing and never finished, or the bucket's one died of age.
5. Nothing.

*After an empty start.* When the builder left files and failed, the tree gets its mark. So the next build of the name goes on with it, and does not get the suspect one back. The build asks the bucket for the
generation as it starts, for 10 seconds at most. Without an answer there is no mark.
The same rule again starts from nothing again.

*When the bucket fails* for `to`, a tree here with a mark counts: nobody knows whether another one is better. Without a mark, the order goes on. So it does when `seed` or `main` fails.
A tree is put aside only when its replacement is complete. The two minutes of a restore are for all names together, and a name that got only the rest of them is not left alone afterwards.

*Two systems* can share a key, and a machine can build for both. The mark names the system, so neither takes the other one's tree.

*While an empty start runs*, the old tree waits beside it. It comes back when the builder did nothing: after a cancel, or when the sandbox did not start. So a tree that the bucket does not have is not lost,
and a tree of a few seconds does not stand before a whole one.

*Out of memory.* pynixd builds again in the same call with fewer cores. Each attempt takes the lock again and chooses its tree again, as today, and the marks lead it back to its own. `empty` counts for the
first attempt alone. When another build of the name saved its tree in between, the next attempt gets that one, which is whole. When the bucket was silent as an empty start began, there is no mark, and the next attempt starts from the bucket's tree.
A build that goes back to the queue for lack of memory (`retry_with_room`, only with `memory_floor_mb`) is a new build: with `empty`, it starts from nothing again.

**The disk.** A tree is 17 to 25 GB. The rented machines have terabytes of their own and end after minutes without work, so nothing makes room there. A restore that lacks room is
left out, as today. `caches()` and `delete_cache()` learn the names, for a machine that has a collector.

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

## What does not change

- **The path of the output.** No name is in it. What a build writes can depend on the tree, as today.
- **A valid output is not built.** When the store or a cache has it, no tree is read or saved, whatever a rule says. `--rebuild` does not help: a check runs on this host only,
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
| A build, for the heads of `to`, `seed` and `main` | the answers | [as above](#on-the-machine), "when the bucket fails" | 120 s for the whole restore, as today | the workers end |

## Upgrade

- Without a name, nothing new is on the wire, and no place of a tree moves.
- An older pynixd in front refuses the keys `labels` and `sandbox.tree`, and fails the build with their names. So a host gets its new rules after its new pynixd. A client's rule that asks for `labels` fails there too.
- `tree.json` gets one more field, `system`. An older pynixd ignores it, and a mark without it counts for each system, as today.
- A pool whose machines have an older installer: pynixd expects the feature from the settings, and the machine does not have it. After two machines the build fails with the reason. So update the installer first.
- The way back: an older pynixd ignores the named trees, and the bucket's rule deletes them. On a machine with a kept disk they stay: delete `<key>@*` by hand.

## Tests

| What | How it fails without the change |
| --- | --- |
| Each row of the table of trees, with and without the trees that it names | another start, or another place |
| Each of the five trees that a build can get, each with a bucket that gives 503, and in the pause after it | a full build beside a good tree |
| Out of memory at the last step, for each row | the half tree is gone |
| Two names on one machine, one after the other and at the same time | one tree with the content of the other, or a build that waits |
| `main` before and after a build with `to = "phone"` | its head changed |
| The first build of a name; another build saves `main` while it runs | `main` is missing; `main` is overwritten |
| A build whose save failed, then another build saves `main`, then the first one again | finished work is lost |
| A failed build with a name, then a second one without `empty`; the first one also with `empty` | the work is lost; the bad tree comes back |
| `empty`, cancelled after a second; then a plain build | an empty tree stands before a whole one |
| Out of memory while another build waits for the same name | the other build changes the tree in between |
| A host's rule that names `to` and a client's with `empty` | `main` is replaced |
| Labels: two files of the host and a client's rule; the same name twice; none; `pynixd-host-rules false`; a plan, a check and a build | a rule sees too few, too many, or those of another derivation |
| A tree for a build without the plugin | it says nothing |
| No bucket; an old installer; an older pynixd in front | a build with the wrong tree and no word |
| Two clients with two names for one derivation | a client that believes its tree is saved |
| Names: empty, 65 characters, `..`, `/`, `@`, not a string | a path outside the tree |
| An untrusted client | the rule counts |

## Steps

1. `labels`. It is useful alone, and Domicile's rule gets one.
2. `Terms.tree`, the feature, and names on the machine and in the bucket.
3. `sandbox.tree` in a rule's answer.
4. Live on the trial pool: two names that take turns, against the same two edits on one tree.

### What a name gains

Two branches of Domicile took turns on one machine of the trial pool, 2026-12-31. Each had changed a comment in one central header, a different one, and each turn changed one more line of a `.cc`.
The times are of the engine build alone, from its start to the end of its save.

| second turn of each branch | shared tree | a tree for each branch |
| --- | --- | --- |
| steps of ninja | 445 | 4 |
| seconds | 84 and 85 | 46 and 46 |

So a name saves about 39 s at each turn here, for two headers that cost about 440 steps. The first build of a name compiles its difference to `main` once. The runs were one after the other, one for each cell and branch.

## Findings

Two reviews on 2026-12-30, with evidence from the code. The first draft had a list `from` and could save nothing; the second had one name `from`, or `null`.

| Finding | Answer | Reason |
| --- | --- | --- |
| A build that runs out of memory starts again in the same call, and would lose its tree each time | accepted | the marks, and `empty` counts once. One lock for all attempts was built first, and two builds could wait for each other: below |
| `from = "main"`, each time, is a full build each time when `main` is not there, and beside a good tree when the bucket fails | accepted | dropped. `seed` counts only while `to` has no tree |
| `null` and "not named" are the same on the wire | accepted | `empty` is a boolean |
| A finished build whose save failed is thrown away when `main` moves | accepted | the mark says what the bucket had for `to`, and not which tree this is |
| A clean build that failed gets the suspect tree back | accepted | the same |
| A clean build that was cancelled leaves an empty tree that counts as whole | accepted | no mark after a cancel |
| An answer that replaces the one before as a whole falls back to `main` and overwrites it | accepted | each field by itself |
| A first tree saved twice can overwrite a newer `main`, and breaks the mark | accepted | one save, and a second look at `main` |
| Two first builds at once can still both write `main` | documented | both trees are whole |
| Nothing deletes a named tree on a rented machine | documented | the machine ends before its disk is full. The second draft made room, and its rule could delete work that the bucket lacks |
| `--rebuild` uses no pool | accepted | the page claimed the opposite |
| An empty start would work without a bucket | not built | above |
| "Save nothing" needs a directory of its own, a rule for the collector, and leaves a lock file each time | accepted | dropped |

After the second review, the maintainer asked for the labels. They took the place of an option `pynixd-tree` with JSON in it, and of `client.options`, with which a rule could read what
the client sent. A client's rule carries all of that by itself. With the option went two findings about it, and the danger that a rule prints an access token from the client's `nix.conf`.

The changes after the second review were not reviewed by a third one. The review of the code compares it with this page.

Two things came out simpler in the code than here before. The mark needs no field `over`: its `generation` can hold the same fact, as for `main` the two are one. And the question for the first tree is asked
once, at the save, and not at the start and again at the save. So a first tree whose save failed is still saved as `main` later.

A review of the code on 2026-12-31 found these, most of them with a test that showed it. Each one has a test now.

| Finding | Answer |
| --- | --- |
| One lock for all attempts of a build that runs out of memory: the next attempt holds the lock of the tree and waits for that of the outputs, and another build has the two the other way round. Both wait for ever | each attempt takes the lock again |
| A name that is slow leaves `main` a few seconds, and `main` is then left alone for ten minutes | no pause for a name without its full time |
| An empty start deletes a tree that a build finished and nobody saved, also when it is cancelled | the old tree waits, and comes back |
| A tree of a second, from an empty start that was cancelled, counts when the bucket fails | the same, and a tree without a mark counts last |
| Two systems with one key: both start from their `main`, and one gets the tree of the other | the mark names the system |
| A sandbox that never started leaves an empty tree with a mark | only a tree with files gets one |
| The client leaves as a build passes, before the tree is marked as not saved | nothing interrupts that step |
| A disk that cannot read `tree.json` fails a build that passed | the tree counts as one without a mark |

## Who should name a tree

An agent that works on a branch for more than one build names a tree after its branch. It costs 6 s for a restore where the machine has another tree, and about $0.07. It gains the difference to the other branches at each turn,
and two agents can build side by side. A single build needs no name.
