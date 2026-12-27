# Settings

`pynixd daemon` reads its settings from the JSON file that `PYNIXD_CONFIG` names.
On NixOS and nix-darwin, the [module](options.md) writes that file. In a container
or on Kubernetes, write it yourself:

```{literalinclude} settings/pynixd.json
:language: json
:caption: pynixd.json
```

```sh
PYNIXD_CONFIG=pynixd.json pynixd daemon
```

The defaults on this page are those of the program. The modules set three of their own:
`ssh_port` and `http_port` are `null` there, and `unix_path` is `/run/pynixd/pynixd.sock`,
or the socket of nix-daemon with `mode = "replace"`.

A setting on the first level is also an environment variable, with `PYNIXD_` in
front: `PYNIXD_HTTP_PORT=8080`. The environment wins over the file. The value of
a list or an object is JSON.

Check a file before you start pynixd with it. The modules do so when they build the
system:

```sh
pynixd check-settings pynixd.json
```

pynixd does not start with a setting inside `stores` that it does not know, such as
a misspelt one. The error names each of them:

```
stores.builder.host_publik_key
  unknown setting 'host_publik_key'. Correct or remove it, or set allow_unknown_store_settings = true to skip it
```

Set `allow_unknown_store_settings` when versions of pynixd that know different
settings read one file. pynixd then skips the setting, and logs a warning that names
it at each start.

Outside `stores`, pynixd ignores most names that it does not know, on the first level and
in a block such as `pressure` or `reverse_initiator`. `check-settings` does not report
them, so compare the spelling with the list below.

Each entry gives the name, the type and the default. An *experiment* is a switch
that can change or go away; [](architecture.md) lists them. The words are in the
[glossary](glossary.md).

## The first level

```{settings} pynixd.config:PynixdSettings
:internal: settings
:foreign: NixConfig
```
