# Reusable Wire Types

Shared types used as fields within requests and responses. These are not protocol operations themselves: they are wire scalars or `WireModel` subclasses that appear as field types in the operations above.

---

## Wire scalars

Single length-prefixed strings on the wire.

### StorePath

```{eval-rst}
.. automodule:: nix_daemon_protocol.store_path
   :members:
   :no-index:
```

### DerivedPath

```{eval-rst}
.. automodule:: nix_daemon_protocol.derived_path
   :members:
   :no-index:
```

### DrvOutput

```{eval-rst}
.. automodule:: nix_daemon_protocol.drv_output
   :members:
   :no-index:
```

### ContentAddress

```{eval-rst}
.. automodule:: nix_daemon_protocol.content_address
   :members:
   :no-index:
```

### NARHash

```{eval-rst}
.. automodule:: nix_daemon_protocol.nar_hash
   :members:
   :no-index:
```

### Signature

```{eval-rst}
.. automodule:: nix_daemon_protocol.signature
   :members:
   :no-index:
```

---

## WireModel Types

### BasicDerivation

```{eval-rst}
.. automodule:: nix_daemon_protocol.basic_derivation
   :members:
   :no-index:
```

### DerivationOutput

```{eval-rst}
.. automodule:: nix_daemon_protocol.derivation_output
   :members:
   :no-index:
```

### UnkeyedValidPathInfo

```{eval-rst}
.. automodule:: nix_daemon_protocol.path_info
   :members:
   :no-index:
```

### ValidPathInfo

```{eval-rst}
.. automodule:: nix_daemon_protocol.valid_path_info
   :members:
   :no-index:
```

### BuildResult

```{eval-rst}
.. automodule:: nix_daemon_protocol.build_result
   :members:
   :no-index:
```

### BuildResources

```{eval-rst}
.. automodule:: nix_daemon_protocol.build_resources
   :members:
   :no-index:
```

### KeyedBuildResult

```{eval-rst}
.. automodule:: nix_daemon_protocol.keyed_build_result
   :members:
   :no-index:
```

### OptMicroseconds

```{eval-rst}
.. automodule:: nix_daemon_protocol.opt_microseconds
   :members:
   :no-index:
```

### Realisation

```{eval-rst}
.. automodule:: nix_daemon_protocol.realisation
   :members:
   :no-index:
```

### Time

```{eval-rst}
.. automodule:: nix_daemon_protocol.wire_time
   :members:
   :no-index:
```

---

## Stderr Stream Types

The Nix daemon stderr stream uses a tagged-union wire format: `[uint64 code][message body]...[uint64 STDERR_LAST]`.

```{eval-rst}
.. automodule:: nix_daemon_protocol.logs
   :members:
   :no-index:
```
