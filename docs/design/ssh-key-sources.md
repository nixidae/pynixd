# SSH keys from a plugin

Status: built. nixidae/nixidae#2509. The maintainer decided (2027-01-02) that pynixd gets a hook for a source of SSH keys, and that the first
source is a plugin outside of this repository. GC roots from Kubernetes objects ([Kubernetes GC roots](kubernetes-gc-roots.md)) move to a hook
of their own after it.

## Problem

pynixd's SSH listener admits the keys of two sets of files. In a cluster those files come from nixkube's configuration, so a new key needs a deploy. A
service that already stores and checks people's keys shall say which ones count.

## What exists

| What | Where | Used here |
| --- | --- | --- |
| The keys and their roles | `SSHKeyring` in `pynixd/ssh_server.py`, one for each listening socket | yes: it asks the sources after the files |
| One line of a key file with its options | `listed_key` in `pynixd/ssh_auth.py` | yes. It answers the same for "not listed" and "listed, and refused here", which is not enough |
| Limits on logins | `Startups`, `login_timeout`, `MAX_KEYS_REFUSED` | as they are |
| The class and the hooks of a plugin | [Plugins](plugins.md), not built | the smallest part: below |
| `module:callable` from a setting | `find_callable` in `pynixd/plugins.py` | yes |
| A group of loops, which a drain leaves alone | `Background` in `pynixd_store/background.py` | yes, one for the plugins alone: the close does not wait for it without an end |

Searched for: key source, keyring, authorized, revoke, disconnect, session registry, in the code, the design pages and the issues. Nothing ends the SSH
sessions of one key today.

## The plugin

```python
class ServerPlugin(ABC):
    def __init__(self, options: Mapping[str, Any]) -> None: ...  # JSON; the plugin checks it
    def attach(self, hooks: ServerHooks) -> None: ...  # before a listener opens; takes the hooks it uses
    async def run(self) -> None: ...  # its one long task


class ServerHooks:  # all three from pynixd.server_plugins
    def ssh_keys(self) -> KeySet: ...


class KeySet:
    async def replace(
        self, keys: Iterable[tuple[str, str]]
    ) -> None: ...  # all keys that count now: "type base64", label
```

```toml
[[server_plugins]]
use = "some_package.keys:Keys"   # module:Class on pynixd's path
options = { url = "https://...", token_file = "/run/secrets/token" }
```

- The name is `server_plugins`, as `plugins` names the files of log filters and `derivation_plugins` belongs to a store.
- `Server` loads them, so each program that embeds it has them. The import is in a thread. The constructor and `attach` are plain functions that do no I/O: pynixd's
  start never depends on what a plugin asks.
- `run` starts after the lease and the store are open, and before the SSH listener. It ends after the last build and before the database closes. So a standby runs
  nothing, and a key that is removed during a drain still ends its sessions.
- There is no hook that nobody uses. The one for GC roots comes with its user.

**A plugin that fails takes nothing else with it.** pynixd's builds and the keys of its files work without it, and a cluster can need them to repair the
source.

| What fails | Then |
| --- | --- |
| the setting has another shape | pynixd does not start, as for each other setting |
| the import, the constructor or `attach` | an error in the log and a metric. pynixd goes on without the plugin, and forgets a `KeySet` that it took |
| `run` raises, or returns | the same, and `run` starts again after a pause that doubles up to a minute. Its last list stays |
| `run` does not end at the close | pynixd waits 5 seconds, and then closes the database and gives the lease back. The process stays until the plugin ends, or the service manager kills it |

This is not `required = true` of [Plugins](plugins.md), nor a store's `derivation_plugins`, which stop the start. nixkube's image has an older environment to start
from when nothing else can serve the new one. It has no plugin from outside, and must start.

A plugin runs in pynixd's process and has all its rights. The rules below protect from its mistakes, and not from its author.

## The hook

- **Always `Role.USER`.** The hook has no role and no option. The deprecated `admin_users` does not raise such a key: a user name is no proof.
- **The files come first.** A key that a file lists gets what the file says, also when its line refuses it: `from=`, an `expiry-time` in the past, or a line that does
  not parse. Listed means that a line which is no comment contains the key's base64. So a limit that the configuration sets stays. And a line with an `expiry-time` in the past
  bans a key that a source still names, from new logins: a file ends no session. A line that admits wins over another one that refuses, as today.
- **A build pod's grant comes before both**, as today. It only narrows.
- **`replace` ends sessions.** pynixd aborts each connection that logged in by a source with a key that no source names any more. It ends every channel, SFTP too. Builds
  of that client end as when a client leaves. A connection that logged in by a file is not touched.
- **No gap.** pynixd reads the files in a thread, and then looks into the set and notes the connection with no wait between them. asyncssh asks again for the signature, and
  nothing waits between that answer and the login. So a key is removed before the look, and refused, or after it, and its connection is known.
- **The note follows the newest answer.** A client can ask for key A and log in with key B. Each answer writes the note of the connection again, and a refusal, a file or a grant
  clears it.
- **Before the first `replace`** there are no such keys, and a login with one is refused at once. A wait was proposed. But then each stranger who tries a key holds a place
  among the logins for as long as the source is away.
- All listening sockets share the sets.

**What `replace` checks.** It parses in a thread, and swaps the list in one step.

- An entry that is no pair of texts, no key, a certificate, more than type and base64, longer than 16 KiB, or RSA below 2048 bits is left out, with a warning. To refuse the
  whole list would keep removed keys, and one person can often write one entry.
- One key two times is one key with two labels. Two keys are the same when their public parts are.
- More than 10,000 entries: an error, and the list before stays. So the service limits how many keys one person has. A label is cut to 200 characters.
- An empty list is good, and ends each session of that source. So a plugin passes on only an answer that is complete.
- `ssh_key_auth` in the log names the first three labels and their number. A label decides nothing.

## When the source is away

- The last list stays, and so does a key that somebody wants to remove. A plugin may end that itself, with `replace([])` after some time.
- After a restart of pynixd no such key works until the first list. Nothing is on the disk. So the configuration needs the key of an administrator.
- Metrics: the time of the last `replace` and the number of keys for each plugin, and whether it runs.
- A removal takes as long as the plugin waits between two questions, and the question.

## nixkube

- `nixkube.pynixd.pythonProjects = [ ./plugin ]` adds Python projects to the environment of central. Each is a directory with a `pyproject.toml`, and nixkube builds
  it in central's own set of packages, for each system. So it cannot bring a second pydantic, and a name that the set has is an error. Not `PYTHONPATH`: each process that pynixd starts would inherit it.
- The image of nixkube has an environment of its own, without these projects, and it can be older. A pynixd from before this hook refuses the setting
  `server_plugins`. So update nixkube first, and add a plugin after it.
- `server_plugins` goes into `nixkube.pynixd.controller.settings`. The check of the settings at build time sees their shape only.
- **The credential is a path in `options`.** nixkube writes the settings into an annotation of the pod, which each account that may read pods can read. A Secret comes in by
  `extraVolumes`. The plugin reads the file at each question, so a new one needs no restart.

## Refused

- **A Kubernetes resource for keys** (`PynixdSSHKey`), the first form of this page. It would be a second copy of keys that a service has, with a namespace and a role
  binding for each person.
- **The plugin writes an `authorized_keys` file.** Nothing ends the sessions, and options in the text would count.
- **The plugin is asked at each login.** Then a login waits for the network, and pynixd does not learn that a key is gone.
- **The whole proposal of `plugins.md` first.** Its other hooks have no user yet, and a hook without one is a guess.

## Tests

| Level | What |
| --- | --- |
| Unit, the keyring | a source's key is `USER`, also with a name in `admin_users`. A file wins: an admitting line, a refusing one, one in the past, one that does not parse. A file that is gone |
| Unit, `replace` | bad keys beside a good one, one key two times, too many, too long, empty, a failed call keeps the list |
| Functional, real SSH | a new key logs in. After its removal new logins fail, and an open session, an idle connection, an SFTP one and a build end; another key goes on. One key in two sources ends with the last. Removal between question and signature. Question for A and login with B. Two listening sockets. Removal during a drain |
| Functional, loading | an import, a constructor and an `attach` that fail: pynixd serves. `run` that raises and that returns starts again and keeps the list. A source that never answers: a file's key logs in at once |
| nixkube | a package from outside is in central's environment, and the plugin of the guide runs there against a server |
| Planted faults | a role from outside, no end of sessions, an empty set after a failed call, a wait between look and note, a note that stays |

## Later: GC roots

The same base serves `PynixdGCRoot`, with a handle whose `replace` takes store paths. Two things differ. No collection may start before the first complete answer, with no limit in
time. And `engine.gc_waits_for` is one text, so two sources would overwrite each other's.

## Not in this version

- When a key was last used.
- Limits for each key: nixidae/nixidae#2342.
- Trusted keys from a plugin.
