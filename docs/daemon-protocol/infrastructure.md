# Core Infrastructure

Base classes, serde contexts, protocol enums, and type aliases that underpin the entire serde system.

---

## Base Classes

### WireModel

The abstract Pydantic base class that auto-generates `to_writer()` and `from_reader()` from type annotations.

```{eval-rst}
.. automodule:: nix_daemon_protocol.wire_message
   :members: WireField, WireModel
   :no-index:
```

### WireString

Abstract base for types that are a single length-prefixed UTF-8 string on the wire.

```{eval-rst}
.. automodule:: nix_daemon_protocol.wire_string
   :members:
   :no-index:
```

### WireRequest / WireResponse

Operation base classes. `WireRequest` auto-registers each op in `WIRE_REGISTRY`.

```{eval-rst}
.. automodule:: nix_daemon_protocol.wire_ops
   :members:
   :no-index:
```

---

## Serde Contexts

Context dataclasses passed through the serialization/deserialization pipeline.

```{eval-rst}
.. automodule:: nix_daemon_protocol.context
   :members:
   :no-index:
```

---

## Protocol Enums

```{eval-rst}
.. automodule:: nix_daemon_protocol.protocol
   :members:
   :no-index:
```

---

## Auth

```{eval-rst}
.. automodule:: pynixd.serde.auth
   :members:
   :no-index:
```

---

## IDs

```{eval-rst}
.. automodule:: nix_daemon_protocol.ids
   :members:
   :no-index:
```

---

## Type Aliases

```{eval-rst}
.. automodule:: nix_daemon_protocol.aliases
   :members:
   :no-index:
```
