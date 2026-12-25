# Nix Daemon Trusted-User Gating

Source: `src/libstore/daemon.cc` in Nix 2.35.

## Ops Requiring `trusted-users`

| Op | Condition | Error message |
|---|---|---|
| `BuildDerivation` | input-addressed (non-CA) derivations | `"you are not privileged to build input-addressed derivations"` |
| `BuildPaths` | `mode == bmRepair` | `"repairing is not allowed because you are not in 'trusted-users'"` |
| `BuildPathsWithResults` | `mode == bmRepair` | same |
| `VerifyStore` | `repair == true` | `"you are not privileged to repair paths"` |
| `AddPermRoot` | always | `"you are not privileged to create perm roots"` |
| `AddBuildLog` | always | `"you are not privileged to add logs"` |
| `AddMultipleToStore` / `AddToStoreNar` | `dontCheckSigs == true` | silently downgraded to `false` for untrusted |
| `AddToStoreNar` | `ultimate == true` | silently downgraded to `false` for untrusted |
| `SetOptions` | each setting but a few (`timeout`, `max-silent-time`, `connect-timeout`, substituters that `trusted-substituters` names, ...) | ignored for untrusted, with a warning |
| `FindRoots` | always | untrusted sees every root, with `{censored}` in place of the names of temporary and runtime roots |

## Ops That Do NOT Require Trusted Status

All read queries (`IsValidPath`, `QueryPathInfo`, `QueryValidPaths`, `QuerySubstitutablePaths`, `QueryReferrers`, `QueryDerivationOutputs`, `QueryMissing`, `QueryRealisation`, etc.), `AddTempRoot`, `AddIndirectRoot`, `BuildPaths`/`BuildPathsWithResults` in normal mode, `BuildDerivation` for CA derivations, `AddToStore`/`AddToStoreNar` with sigs checked, `AddTextToStore`, `EnsurePath`, `NarFromPath`, `OptimiseStore`, `SyncWithGC`, `RegisterDrvOutput` (Nix 2.36 and pynixd: with a trusted signature), `CollectGarbage` (except `ignoreLiveness` — rejected for everyone).

## Authentication Flow

1. Daemon creates socket with mode `0666`
2. Client connects → daemon calls `getPeerInfo(remote.get())` → `SO_PEERCRED` gets PID, UID, GID
3. `authPeer(peer)` matches the user and the group against `trusted-users` and `allowed-users` in nix.conf
4. If neither list matches, or the group is `build-users-group` → connection rejected entirely
5. If only `allowed-users` matches → `TrustedFlag = NotTrusted`
6. If `trusted-users` matches → `TrustedFlag = Trusted`
7. The `TrustedFlag` is passed to `performOp()` which gates operations per the table above
