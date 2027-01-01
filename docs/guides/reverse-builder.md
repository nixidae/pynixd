# Use a builder behind NAT

A laptop or a home server has no address that others can reach. A *reverse
builder* connects out instead. It runs pynixd and dials the *controller*, the
pynixd that has the builds. The controller then sends builds over that
connection.

## Make the keys

Each side proves who it is with a key.

On the builder, make the key it answers with:

```console
$ sudo mkdir --parents /var/lib/pynixd
$ sudo ssh-keygen -t ed25519 -N "" -f /var/lib/pynixd/builder_key
```

The controller makes its key at the first start, in
`/var/lib/pynixd/reverse_acceptor_key`. Print the public half:

```console
$ sudo ssh-keygen -y -f /var/lib/pynixd/reverse_acceptor_key
```

## The controller

```{literalinclude} reverse-controller.nix
:language: nix
```

`authorized_builder_keys` holds the public keys of the builders. It has no
default. The value `null` accepts any key, but only from the controller itself:
for a tunnel that ends there and checks the builder in its own way. pynixd then
refuses a builder at another address, and logs `reverse_builder_unpinned_remote`.

## The builder

```{literalinclude} reverse-builder.nix
:language: nix
```

- `store_id` is the name of the builder in the state and the metrics of the
  controller. The controller refuses the name of a store in its own
  configuration, also while that store is down.
- `system_features` offers a feature. A label, which is a name of your own or one such as
  `big-parallel`, needs nothing more when pynixd manages the store of the builder. A builder
  that gives its builds to a Nix daemon needs it in `nix.settings.system-features` too, or that
  daemon refuses the build. `kvm` and `uid-range` always need it there. Nix has
  `recursive-nix` and `ca-derivations` when the experimental feature of that name
  is on. A build of a content-addressed output needs `ca-derivations` here, also
  when the derivation does not name it. A fixed output, such as the result of
  `fetchurl`, does not.
- `max_jobs` is how many builds the builder takes at once. Without it, the
  builder takes `max-jobs` of its Nix.
- Without `controller_keys`, the builder records the first controller that logs
  in and refuses another one later.

The builder dials again when the connection ends, with a longer wait each time, up to
a minute. The controller remembers the systems and the features of a builder for seven
days, also when it restarts. Until then, a build that needs them waits for the builder.
After that, it fails at once. `reverse_acceptor.remember_platforms` changes the time,
in seconds. A build also does not wait for a builder whose machine just failed it: when no
other builder can do it, it fails.

A program that runs pynixd as a library can stop a builder without a lost build.
`Server.leave` tells each controller that the builder leaves. The controller then sends
no new build, collects the outputs of the builds that run, and closes the connection.

## Check it

The controller shows the builder as a store:

```console
$ sudo pynixd state --section stores
```

One builder can serve more controllers. Give each one an entry in
`more_reverse_initiators`.
