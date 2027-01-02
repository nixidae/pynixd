# One connection, one operation

You run a `nix` command, and it connects to pynixd. It then sends one request
after the other, and disconnects at the end. This page follows the connection and
one request in it, from the first byte to the answer. Every request takes this
way, a small question and a large build alike.

## The words

[How pynixd works](index.md) explains the main words: client, session, operation,
store path, signature, local store, relay and managed store. This page needs two
more:

- **Trusted user**: a user who can change how the daemon works, and add paths
  without a signature. `trusted-users` in `nix.conf` names them. Any other user is
  *untrusted*, and most users are.
- **Feature**: an extra part of the protocol that not every Nix knows, such as a
  garbage collection of only the paths that you name.

## From the connection to the answer

```{graphviz} operation.dot
```

Blue is the client, green is pynixd, yellow is data on the disk, purple is another
program, and red is a refusal or an error. A dashed arrow is data that moves.

1. **The client connects.** On the same machine it uses a Unix socket. From
   another machine it uses SSH, with a store address that starts with `ssh-ng://`.
2. **pynixd finds out who it is.** This happens before it reads anything.
   - *On the socket*, the kernel says which user is at the other end. pynixd
     compares the user with `trusted-users` and `allowed-users`. A user in neither
     list is refused. The default allows everybody, and trusts only root.
   - *On pynixd's own SSH port*, the key decides, and not the user name.
     `ssh_admin_keys` makes a client trusted, and `ssh_user_keys` makes it
     untrusted. So does a plugin in `server_plugins` with a key that neither
     list has. pynixd refuses each other key. The NixOS module leaves
     this port off.
   - *Through the SSH server of the machine*, pynixd sees a local client with the
     name of the login user. This needs the mode `replace`, and a user other than
     root.
3. **Both sides say what they can do.** This is the handshake. They take the lower
   of their two protocol versions, and the features that both know. pynixd also
   tells the client if it is trusted.
4. **The client sends its options.** This is an operation too, and normally the
   first one. The options are what you wrote on the command line. pynixd keeps them
   for the session. Everybody can set the common ones, such as `--keep-going` and
   `--cores`. Of the other settings, pynixd takes only a few from an untrusted
   client, and warns about the rest. Nix sends no options over `ssh-ng://`.
5. **pynixd reads one operation**: a number that names it, then the arguments. The
   next one waits, because a session does one operation at a time. Many sessions
   run at the same time.
6. **pynixd applies the rules for this client.** Some operations are only for
   trusted users, such as the repair of a path. Others are for everybody, but
   change: an untrusted client cannot switch off the check of the signatures.
7. **The local store does the work.** There are two ways:
   - *Managed store*: pynixd reads the database or changes the store itself.
   - *Relay*: pynixd sends the same operation to `nix-daemon` and waits. It keeps a
     few connections open, and uses one again only for a client with the same
     options. For other options it opens a new connection, and sends them first.

   A build replaces this step. It normally goes through a plan and a queue:
   [A client asks for a build](build-paths.md), and then
   [One build, from the queue to its outputs](build-derivation.md).
8. **pynixd sends the answer**, and reads the next operation.

## Log lines and the answer share one connection

A build can print for an hour before its answer is ready. The client shows those
lines at once, but there is only one connection. So each answer has two parts:

```text
the request  →
             ←  log line
             ←  log line
             ←  "end of the log"
             ←  the answer
```

The first part can hold lines of text, and also progress: "this download starts",
"so many bytes". Most operations send nothing in it. On a relay, pynixd passes each
line on as soon as `nix-daemon` sends it.

An error takes the place of the end:

```text
the request  →
             ←  log line
             ←  error
```

After an error there is no answer. The client prints the text after `error:`. A
build that fails is often a normal answer, which holds the result of each build.

## When something fails

| What is wrong | What you see | The connection |
| --- | --- | --- |
| The user is not in `allowed-users` | The client cannot open the store. The original Nix, not a fork of it, says `protocol mismatch`. | closes |
| The SSH key is in no list | SSH refuses the login. | never opens |
| The client is a very old Nix, before protocol 1.35 | The connection ends without a reason. The log of pynixd has it. | closes |
| pynixd refuses the operation before the work starts, such as a build that repairs, for an untrusted user | `error:` with the reason | closes |
| One request of an untrusted client holds more than `untrusted_request_bytes`, 256 MiB by default. A NAR does not count. | `the request is larger than this server takes from a client it does not trust` | closes |
| The operation fails while it runs, such as a request for a path that no substituter has | `error:` with the reason | stays open |
| The client asks for the files of a path that is not valid | `path '…' is not valid` | closes |
| pynixd does not know the operation | `error: Unsupported operation` with the number | closes |
| A managed store gets a question that only `nix-daemon` can answer | `error:` with `runs no Nix daemon` | stays open |
| The store is not open, because pynixd starts or stops | `error:` with `is not open` | stays open |
| `nix-daemon` behind a relay does not answer | `error:` with the reason. pynixd gives a simple question a time limit, and a build none. | stays open |

pynixd closes the connection when it cannot be sure where the next message starts.
Arguments can still be on the way, or half of an answer is sent. Like Nix, it also
closes when it refuses an operation before the work starts.

## When the client goes away

You press Ctrl-C, and the connection closes. pynixd watches each connection, also
while an operation runs, and it stops the session at once. A broken network closes
nothing. On its own SSH port, pynixd notices it after about a minute.

- **A build** stops when no other client waits for it, on this machine or on a
  builder. When one does, the build continues for that client.
- **A store path that was on the way in** is deleted. The database never listed it.
- **The temporary roots** of the session end. The garbage collector can now take a
  path that only this client held.

When pynixd itself stops, each client with a running operation gets the error
`pynixd: server is shutting down`. An upgrade normally does not interrupt the
clients. The old process gives each idle client on the Unix socket to the new one, with
its temporary roots, and the client keeps its connection. The old process stays until
its other sessions and its builds end.
[Upgrade without losing builds](../guides/upgrades.md) has the exceptions.

## Where in the code

| Step | File | Definition |
| --- | --- | --- |
| 1: the Unix socket | `pynixd/unix_server.py` | `serve_unix_clients` |
| 1: SSH | `pynixd/ssh_server.py` | `start_ssh_server` |
| 2: the user | `pynixd/trust.py` | `authorise` |
| 2: the SSH key | `pynixd/ssh_server.py` | `SSHKeyring` |
| The session, from start to end | `pynixd/proxy.py` | `DaemonProxy.run` |
| 3 | `pynixd/proxy.py`, `pynixd/handshake.py` | `DaemonProxy.handshake`, `server_handshake` |
| 4 | `pynixd/handlers/set_options.py`, `pynixd/session_options.py` | `SetOptionsHandler`, `session_options` |
| 5 and 8, and what an error does | `pynixd/proxy.py` | `DaemonProxy.op_loop` |
| 6: operations with a rule or a body | `pynixd/handlers/_base.py` | `HANDLER_REGISTRY` |
| 6: all other operations | `nix-daemon-protocol/src/nix_daemon_protocol/wire_ops.py`, `pynixd/proxy.py` | `WIRE_REGISTRY`, `DaemonProxy.execute` |
| 7: managed store | `pynixd/store/engine_store.py` | `EngineStore.execute` |
| 7: relay | `pynixd/store/daemon.py` | `DaemonStore.call` |
| 7: the shared connections | `pynixd/store/pool.py` | `ConnectionPool` |
| Log lines to the client | `pynixd/connection.py` | `ClientConn.send` |
| The client goes away | `pynixd/hangup.py` | `wait_for_socket_hangup`, `ssh_hangup` |
| pynixd stops | `pynixd/sessions.py` | `ClientSessions.shutdown` |
| An idle client moves to a new process | `pynixd/proxy.py`, `pynixd/unix_server.py` | `DaemonProxy.move`, `serve_adopted` |

[Daemon Protocol Implementation](../daemon-protocol/index.md) has every operation
and its fields.
