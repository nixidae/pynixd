# pynixd-nel

NEL, the Nix Expression Language in pynixd. A trusted client sends a function in Nix with its request, and the function
names the pool of machines for single builds:

```sh
pynix build --file . --attr chromium --option pynixd-route '
  { drv, lib }: lib.optionalAttrs (drv.pname == "chromium-unwrapped") { pool.name = "big"; }'
```

This project is a plugin of pynixd (`provisioning.route_plugin`), and the only part of pynixd that needs huggorm, and so
Nix's own evaluator. `packages.pynixd-nel` is pynixd with the plugin in its environment.

- For a user: [Customize where each build runs](https://nixidae.org/pynixd/guides/build-routes.html).
- How it works: [A client's rule sends single builds to a pool](https://nixidae.org/pynixd/design/build-routes.html).
