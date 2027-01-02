# Serve a binary cache

pynixd serves its local store as a binary cache over HTTP. Any Nix client can
substitute from it.

## Make the signing key

A client takes a path only if a key that it trusts signed the path.

```console
$ sudo mkdir --parents /var/lib/pynixd
$ sudo nix-store --generate-binary-cache-key cache.example.org-1 \
    /var/lib/pynixd/cache.secret /var/lib/pynixd/cache.public
```

## Configure the server

```{literalinclude} binary-cache.nix
:language: nix
```

nginx holds the certificate. pynixd can do that itself with `https_port`,
`https_cert` and `https_key`.

`http_host` is every interface when you leave it out. The port also serves
`/metrics` without a password (`http_metrics_no_auth`), so keep it on the
loopback, or behind a proxy that you control.

## What gets a signature

`secret-key-files` is a setting of Nix, and it signs what is built on this
machine from now on. Paths that came from another cache keep the signature of
that cache.

Outputs that a remote builder made are signed only when pynixd manages the store
([Run without nix-daemon](no-daemon.md)). A relay leaves its store to nix-daemon,
and pynixd logs a warning at the start.

Sign the paths that are there already:

```console
$ sudo nix store sign --all --key-file /var/lib/pynixd/cache.secret
```

That command signs paths. A store with content-addressed derivations also has a build trace: its entries say which
output each derivation has, and each entry has signatures of its own. pynixd signs the entries of new builds. Sign
those that are there already:

```console
$ sudo pynixd sign-build-trace --dry-run
       120  to sign
       340  had the signature already
      1080  left: the output has one, and its derivation does not name it (--unproven signs these)
$ sudo pynixd sign-build-trace
```

It signs an entry when the output has a signature of this store, and the derivation itself names the output. The
derivation of a floating content-addressed output does not name it, and neither does one that the store no longer has.
Nothing in the store proves such an entry: a trusted client can have written it, or a builder took the output from a
cache of its own. `--unproven` signs these too. Use it only when you trust everybody who recorded entries in this
store ([the trust page](../trust.md)). Without the option the command is still no wall against a trusted client, who can
also add a derivation.

If you trust those who recorded entries only since some day, use `--unproven-after ID`. It signs the unproven entries
whose `id` in the table `BuildTraceV3` is higher. A later entry has a higher `id`, so the highest one in a backup of
that day is the value to give.

You can stop the command at any time, and run it again for the rest. It looks at the entries of this store only, and
not at those of a store under it.

## Use the cache

On each client:

```nix
{
  nix.settings = {
    extra-substituters = [ "https://cache.example.org" ];
    extra-trusted-public-keys = [ "cache.example.org-1:..." ];
  };
}
```

Check it from a client:

```console
$ nix store info --store https://cache.example.org
Store URL: https://cache.example.org
```

A path with no trusted signature fails with `lacks a signature by a trusted key`.

## A client behind a slow link

The same cache has a second address, `/zstd`. There pynixd compresses each path as it sends it:

```console
$ nix copy --from https://cache.example.org/zstd /nix/store/...-nixos-system-phone
```

It works as a substituter too. Use the plain address on the same host and on a fast network: compression costs the
server a core for each 300 MiB/s.

A client that has no route to the cache can get one through ssh, from the host that runs pynixd:

```console
$ ssh -R 8080:127.0.0.1:8080 root@phone nix copy --from http://127.0.0.1:8080/zstd /nix/store/...-nixos-system-phone
```

`nix copy --to 'ssh-ng://phone?compress=true'` does much less. ssh made 60 MB of a browser 52 MB, and zstd makes it 27 MB.

A download that breaks off ends the copy. Run the command again: it goes on with the paths that are not complete.

## Paths that the store does not hold

pynixd also answers for the binary caches it knows itself. It asks all of them at
the same time, and streams the path from the best one. `http_upstream_race =
false` serves the local store alone.

If one of those caches does not answer, a client that asks for a NAR can get a 503. Nix
then asks again. The log line `http_cache_nar_unanswered` names the cache.

## Passwords and uploads

`http_user` with `http_pass`, or `http_htpasswd`, asks each client for a password.
`http_upload_dir` lets clients push with `nix copy --to`, and needs a password. The
settings file is in the Nix store, which every user can read, so prefer
`http_htpasswd`: it names a file.
