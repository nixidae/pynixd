# Let other machines use it over SSH

pynixd has an SSH server of its own. A Nix client on another machine reaches the store
through it with an `ssh-ng://` address, and needs no account on this machine.

## Configure the server

```{literalinclude} ssh-clients.nix
:language: nix
```

- `ssh_port` turns the server on. The module leaves it off. The usual port is 2234, so
  OpenSSH keeps 22.
- `ssh_host` is the address to listen on. Empty is every interface. Without it, only this
  machine can connect.
- `ssh_host_key` is the private key of the server. pynixd makes the file at the first
  start. Without the setting it makes a new key at each start, and every client then
  refuses the server.
- The module does not open the firewall, so the example does.

## Who may connect

Both lists name files in the format of `authorized_keys`. pynixd reads them at each login,
so a new key needs no restart. With no key in either list, nobody can log in.

| Setting | The client is | Like |
| --- | --- | --- |
| `ssh_admin_keys` | trusted | a user in `trusted-users` of Nix |
| `ssh_user_keys` | not trusted | every other user |

Give a key trust with care: a trusted client can add paths that nobody signed, and can
change settings of the daemon. For Nix that is the same as root on this machine.

The key decides, not the user name. A client can send any name in the address.

The options in front of a key apply as in `sshd`:

- `from` limits the addresses, and `expiry-time` ends the key.
- `command` replaces the command that the client sends. With
  `command="nix-daemon --stdio --force-untrusted"`, the client is not trusted, also with
  a key in `ssh_admin_keys`.
- Options about terminals and forwarding, such as `no-pty`, have no effect: pynixd has
  neither.
- With any other option, pynixd refuses the key and logs the reason. The other keys of
  the file still work.

A program can give pynixd more keys, which are never trusted: a class that `server_plugins`
names gets them from a service that knows your people.
[The page about the design](../design/ssh-key-sources.md) has the interface. A key in one of
the two lists gets what its line says, also when a plugin names it too. So a line with an
`expiry-time` in the past bans a key from new logins. pynixd works without a plugin that fails, and
`server_plugin_failed` or `server_plugin_not_loaded` in the log says why.

## Connect

Get the host key of the server, over a way that you trust:

```console
$ sudo ssh-keygen -y -f /var/lib/pynixd/ssh_host_key
```

On the client, add it to `known_hosts` as `[nix.example.org]:2234 ssh-rsa AAAA...`. Then
name the store:

```console
$ nix store info --store ssh-ng://nix@nix.example.org:2234
$ nix build --store ssh-ng://nix@nix.example.org:2234 nixpkgs#hello
```

The second command builds on the server, and the result stays there. To use the server as a
builder for the client's own store, name the same address in `builders` of the client. The
nix-daemon of the client connects then, as root, so the key and `known_hosts` are those of
root.

## When a login fails

The log of the server says why:

```console
$ journalctl --unit pynixd --grep 'ssh_too_many_keys|ssh_startups_full'
```

- `ssh_too_many_keys`: the client offered 20 keys, and pynixd takes none of them. The client
  prints `Too many authentication failures`. This happens when its SSH agent holds many
  keys. Name the one key to use, in the client's `~/.ssh/config`:

  ```
  Host nix.example.org
    IdentityFile ~/.ssh/id_ed25519
    IdentitiesOnly yes
  ```

- `ssh_startups_full`: too many connections have not logged in yet, and pynixd closed a new
  one. `peer` is its address. `ssh_max_startups` is the limit, 100 by default. The addresses
  share the places, and all clients behind one load balancer count as one address.

With neither event, look at [the keys](#who-may-connect). At `log_level = "INFO"`, the event
`ssh_key_auth` names each key that a client offers, and its `role` is empty when pynixd does
not take the key. `labels` is there for a key from a plugin. When a plugin stops naming a
key, `ssh_sessions_ended` counts the connections that pynixd closed for it.
