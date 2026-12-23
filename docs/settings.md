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

A setting on the first level is also an environment variable, with `PYNIXD_` in
front: `PYNIXD_HTTP_PORT=8080`. The environment wins over the file. The value of
a list or an object is JSON.

pynixd ignores a name on the first level of the file that it does not know.

Each entry gives the name, the type and the default. An *experiment* is a switch
that can change or go away; [](architecture.md) lists them. The words are in the
[glossary](glossary.md).

## The first level

```{settings} pynixd.config:PynixdSettings
:internal: settings
:foreign: NixConfig
```
