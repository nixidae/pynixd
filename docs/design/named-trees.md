# Name the saved tree of a build

Status (2026-12-30): a proposal, no code. nixidae/nixidae#2463, nixidae/nixidae#2456, nixidae/nixidae#2465.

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

Two fields:

- **`from`**: a list of names. The build starts from the first tree that exists. An empty list is an empty start.
- **`to`**: the name to save as. `null` saves nothing.

`main` is the name of the shared tree. Without `to`, it is `main`. Without `from`, it is the tree of `to`, then `main`.

| Option | Starts from | Saves as |
| --- | --- | --- |
| none | `main` | `main` |
| `{ "to": "phone" }` | `phone`. When there is none, `main` | `phone` |
| `{ "to": "phone", "from": [ "main" ] }` | `main`, each time | `phone` |
| `{ "to": null }` | `main` | nothing |
| `{ "from": [], "to": null }` | empty | nothing: a clean build |
| `{ "from": [] }` | empty | `main`: replaces a tree that is suspect |

**A name goes beside the key, and not in its place.** The key is a hash of the prepared source and the tools. A name picks one of several trees with that
key. So a tree never meets other tools than those that made it. A new Chromium version has a new key, and all names start empty there.
[The terms](build-terms.md#findings) refused a key from a rule for this reason, and that stays.

**A name** has 1 to 64 letters, digits, `.`, `_` and `-`, and starts with a letter or a digit. `/` is refused, so `feature/x` needs another spelling. The
builder checks the name again.

### The first full build is kept for all

When no tree in `from` exists, the build starts empty: about 15 minutes more on 192 cores. If each client names its own tree, nobody saves `main`, and each
name pays that once for each Chromium version. So such a build saves its tree twice: as `to`, and as the last name in `from`. That costs one more upload, about
6 seconds. It does not count for `from = []` or `to = null`.

The same rule repairs a `main` that died of age because builds only read it.

### Who says it

The rules of the host come first, then the option, then the rule of the client. The last one that says something counts, as a whole. This is another order than for
[limits](rules.md#limits), where the host's rule wins over the options. There pynixd cannot tell a typed option from one in `nix.conf`. An option with the name
`pynixd-tree` is always meant.

- The option needs no rule. It counts for each build of the command that gets `impure-cache`, by a rule or by its derivation. When no build does, the client reads that.
- Trusted clients only, as for each `pynixd-` option.
- An answer that is no such JSON, or a name that is refused, fails the build before its inputs.

### On the machine

`Terms` gets the field `tree`, only when somebody named one. It needs a feature of its own, `pynixd-tree-names`, so a builder that cannot do it is no candidate.

- **A directory and a lock for each name**: `<cache_root>/<key>@<name>/tree`. No key has an `@`. `main` keeps `<cache_root>/<key>`. A build holds the lock of `to` alone.
  So two builds with one key and two names run side by side, which they cannot today.
- **A start from another name reads the bucket**, and not the directory of that name here: another build can be changing it. This costs a restore of about 6 seconds, also
  on a machine that has the tree.
- **`to = null`** gets a directory `<key>@.<random>` with a lock of its own. It goes after the build. The collector takes one that a killed pynixd left.
- **The tree that is here counts** when its lock is held, it has the name of `to`, and that name comes first in `from`. The mark then says as today whether it is newer than the bucket's.
  In each other case it is put aside.
- **After a failed build** the tree stays here with the generation it came from. The next build of the name goes on with it, as long as the bucket has no newer one. A build with
  `from = []` starts empty again.
- **In the bucket**: `trees/<system>/<key>/named/<name>/`, with a head and generations like those of `main`. `main` keeps its place. The rule for the age is about
  `trees/`, so it counts there too.

**Only with a bucket.** A store that keeps its trees on its own disk does not offer the feature. The build then fails before its inputs, and says that the pool has no bucket. No
machine starts. To start from another name there means to copy 17 GB in a million files, and the pools with a volume are the ones that go away.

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

`client.options`: the `pynixd-` options that the client sent on this connection, by name, as text. The text of `pynixd-rule` is not among them. So a host's rule can read
`pynixd-tree`, or answer by the user or the SSH key.

| | | |
| --- | --- | --- |
| **`pynixd-` options only** | recommended | each has a known name, and a wrong one gets a warning. The client sent it on purpose |
| All options, those of Nix too | possible | a client sends its whole `nix.conf`, access tokens too, and nothing marks what was typed. A rule that fails can print them |
| Free names, `pynixd-x-…` | later | a rule could define its own option. pynixd could not warn about a wrong name |

`ClientFacts` says today that pynixd checked each fact itself. This one is what the client says. Its text will say so.

## What does not change

- **The path of the output.** Neither the option nor the name is in it. What a build writes can depend on the tree, as today.
- **A valid output is not built.** When the store or a cache has it, no tree is read or saved, whatever the option says. `--rebuild` builds again, and then the option counts.
- **Two builds that save as one name.** On one machine the lock makes them take turns. On two machines the last save counts. ninja compares the tree with the sources each time.
- **A second client that joins a running build.** The first one's names count. The other one reads that its own do not, and nothing is saved under its name.

## Trust

A trusted client can already change the shared tree with any build. With a name it can also choose which one. No wall goes away, as names are no permission: each trusted client
can start from and save as each name. [Trust](../trust.md) says so in the same commit.

## Waits

| Who waits, for what | What ends it | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- |
| A build, for the lock of its name | the other build of this name ends | the lock is free | as today for a key | as today |
| A build, for each head in `from` | the answer | counts as a failed restore: the build starts empty and says so | 120 s for the whole restore, as today | the workers end |
| A build, for the second save of a first tree | it is written | the build passes, and the log says so | 120 s more, only for a build that started empty | the first save counts |

A head that cannot be read is a failure, and not a tree that is not there. So a build that starts empty because of a fault does not save over the last name in `from`.

## Upgrade

- Without the option, nothing new is on the wire, and no place of a tree moves.
- An older pynixd in front warns about the unknown setting `pynixd-tree` and builds with the shared tree. It then saves there too.
- A pool whose machines have an older installer: pynixd expects the feature from the settings, and the machine does not have it. After two machines the build fails with the reason. So update the installer first.
- The way back: an older pynixd ignores the named trees, and the bucket's rule deletes them.

## Tests

| What | How it fails without the change |
| --- | --- |
| Each row of the table of options, with and without the trees that it names | another start, or another place |
| Two names on one machine, one after the other and at the same time | one tree with the content of the other, or a build that waits |
| `main` before and after a build with `to = "phone"` | its head changed |
| The first build with two saves; the same with a head that gives 503 | `main` is missing; `main` is overwritten |
| A failed build with a name, then a second one; both also with `from = []` | the work is lost; the bad tree comes back |
| `to = null`: pass, fail, cancel, kill | a directory that stays |
| The collector during each of these | a tree in use is gone |
| No bucket; an old installer; an older pynixd in front | a build with the wrong tree and no word |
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

## Open

For the maintainer:

- The option's name. The wish said `cache-key`. A client only sends names with `pynixd-`, and the value is no key, so this page says `pynixd-tree`.
- `{ "seed": "main", "to": "phone" }` in the wish. Here the second build of `phone` starts from `phone`, and not from `main` again, so `{ "to": "phone" }` is all that is needed.
- What a rule can read: [above](#what-a-rule-can-read).
