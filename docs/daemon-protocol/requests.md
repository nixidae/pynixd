# Requests & Responses

All the operations that pynixd reads, organized by op code. Each operation module defines a `*Request` (subclass of `WireRequest`) and a `*Response` (subclass of `WireResponse`).

The standard operations below live in `nix_daemon_protocol`. Operations in the `pynixd.daemon_extensions` namespace are private pynixd additions beyond the standard Nix daemon protocol. Forwarding and extension fallback are pynixd daemon-dispatch policy, not codec behavior.

---

## Standard Operations

### Op 1 — IsValidPath

```{eval-rst}
.. automodule:: nix_daemon_protocol.is_valid_path
   :members:
   :no-index:
```

---

### Op 6 — QueryReferrers

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_referrers
   :members:
   :no-index:
```

---

### Op 7 — AddToStore (streaming request)

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_to_store
   :members:
   :no-index:
```

---

### Op 9 — BuildPaths

`forward = False`

```{eval-rst}
.. automodule:: nix_daemon_protocol.build_paths
   :members:
   :no-index:
```

---

### Op 10 — EnsurePath

```{eval-rst}
.. automodule:: nix_daemon_protocol.ensure_path
   :members:
   :no-index:
```

---

### Op 11 — AddTempRoot

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_temp_root
   :members:
   :no-index:
```

---

### Op 12 — AddIndirectRoot

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_indirect_root
   :members:
   :no-index:
```

---

### Op 14 — FindRoots

```{eval-rst}
.. automodule:: nix_daemon_protocol.find_roots
   :members:
   :no-index:
```

---

### Op 19 — SetOptions

```{eval-rst}
.. automodule:: nix_daemon_protocol.set_options
   :members:
   :no-index:
```

---

### Op 20 — CollectGarbage

```{eval-rst}
.. automodule:: nix_daemon_protocol.collect_garbage
   :members:
   :no-index:
```

---

### Op 21 — QuerySubstitutablePathInfo

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_substitutable_path_info
   :members:
   :no-index:
```

---

### Op 23 — QueryAllValidPaths

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_all_valid_paths
   :members:
   :no-index:
```

---

### Op 26 — QueryPathInfo

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_path_info
   :members:
   :no-index:
```

---

### Op 29 — QueryPathFromHashPart

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_path_from_hash_part
   :members:
   :no-index:
```

---

### Op 30 — QuerySubstitutablePathInfos

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_substitutable_path_infos
   :members:
   :no-index:
```

---

### Op 31 — QueryValidPaths

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_valid_paths
   :members:
   :no-index:
```

---

### Op 32 — QuerySubstitutablePaths

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_substitutable_paths
   :members:
   :no-index:
```

---

### Op 33 — QueryValidDerivers

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_valid_derivers
   :members:
   :no-index:
```

---

### Op 34 — OptimiseStore

```{eval-rst}
.. automodule:: nix_daemon_protocol.optimise_store
   :members:
   :no-index:
```

---

### Op 35 — VerifyStore

```{eval-rst}
.. automodule:: nix_daemon_protocol.verify_store
   :members:
   :no-index:
```

---

### Op 36 — BuildDerivation

`forward = False`

```{eval-rst}
.. automodule:: nix_daemon_protocol.build_derivation
   :members:
   :no-index:
```

---

### Op 37 — AddSignatures

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_signatures
   :members:
   :no-index:
```

---

### Op 38 — NarFromPath (streaming response)

```{eval-rst}
.. automodule:: nix_daemon_protocol.nar_from_path
   :members:
   :no-index:
```

---

### Op 39 — AddToStoreNar (streaming request)

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_to_store_nar
   :members:
   :no-index:
```

---

### Op 40 — QueryMissing

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_missing
   :members:
   :no-index:
```

---

### Op 41 — QueryDerivationOutputMap

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_derivation_output_map
   :members:
   :no-index:
```

---

### Op 42 — RegisterDrvOutput

```{eval-rst}
.. automodule:: nix_daemon_protocol.register_drv_output
   :members:
   :no-index:
```

---

### Op 43 — QueryRealisation

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_realisation
   :members:
   :no-index:
```

---

### Op 44 — AddMultipleToStore (streaming request)

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_multiple_to_store
   :members:
   :no-index:
```

---

### Op 45 — AddBuildLog

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_build_log
   :members:
   :no-index:
```

---

### Op 46 — BuildPathsWithResults

`forward = False`

```{eval-rst}
.. automodule:: nix_daemon_protocol.build_paths_with_results
   :members:
   :no-index:
```

---

### Op 47 — AddPermRoot

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_perm_root
   :members:
   :no-index:
```

---

### Op 48 — QueryActiveBuilds (Determinate Nix)

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_active_builds
   :members:
   :no-index:
```

---

### Op 49 — AddTempRoots

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_temp_roots
   :members:
   :no-index:
```

---

### Op 50 — QueryPathInfos (Determinate Nix)

```{eval-rst}
.. automodule:: nix_daemon_protocol.query_path_infos
   :members:
   :no-index:
```

---

### Op 1000 — SubmitOutput

```{eval-rst}
.. automodule:: nix_daemon_protocol.submit_output
   :members:
   :no-index:
```

---

### Op 1001 — AddToStoreScanning (streaming request)

```{eval-rst}
.. automodule:: nix_daemon_protocol.add_to_store_scanning
   :members:
   :no-index:
```

---

## Pynixd Extensions

### Op 101 — PynixdCollectGarbage

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.pynixd_collect_garbage
   :members:
   :no-index:
```

---

### Op 104 — QueryClosure

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.query_closure
   :members:
   :no-index:
```

---

### Op 105 — QueryClosureWithInfo

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.query_closure_with_info
   :members:
   :no-index:
```

---

### Op 106 — QueryDerivationOutputMapBatch

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.query_derivation_output_map_batch
   :members:
   :no-index:
```

---

### Op 107 — SignPathInfo

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.sign_path_info
   :members:
   :no-index:
```

---

### Op 108 — ProbeSystems

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.probe_systems
   :members:
   :no-index:
```

---

### Op 109 — ProbeFeatures

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.probe_features
   :members:
   :no-index:
```

---

### Op 110 — PynixdRootsReport

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.pynixd_roots_report
   :members:
   :no-index:
```

---

### Op 111 — PynixdState

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.pynixd_state
   :members:
   :no-index:
```

---

### Ops 112 and 113 — PynixdHostHealth, PynixdHostHealthStream

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.pynixd_host_health
   :members:
   :no-index:
```

---

### Op 114 — PynixdGhaCacheWait

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.pynixd_gha_cache_wait
   :members:
   :no-index:
```

---

### Op 121 — PynixdTakeSpans

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.pynixd_take_spans
   :members:
   :no-index:
```

---

### Op 122 — PynixdSignBuildTrace

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.pynixd_sign_build_trace
   :members:
   :no-index:
```

---

### Ops 116 to 119 — QueryDeltaMissing, AddDeltaFiles, QueryDeltaManifest, ReadDeltaFiles (framed bodies)

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.delta
   :members:
   :no-index:
```

---

### Op 120 — BuildWithTerms

```{eval-rst}
.. automodule:: pynixd.daemon_extensions.build_with_terms
   :members:
   :no-index:
```
