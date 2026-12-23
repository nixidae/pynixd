# Deferred Derivation Resolution — Approaches Tried

A record of August 2026. The last approach works, and
`pynixd/goals/resolution.py` holds it. pynixd parses and hashes with its own
code now, so the module and method names below are of that time.

## Problem
A non-CA derivation depends on a CA derivation. At evaluation time, Nix
can't compute the output path because the CA output is unknown. The .drv
file stores `path=""` for each output — this is a **deferred** derivation.

The deferred derivation's env contains `downstream_placeholder(drv, out)`
strings that must be replaced with actual CA output paths before building.

## Approaches

### 1. Delegate to CADerivationHandler (DIDN'T WORK)
`DerivationHandler` saw `output.path == ""` and dispatched to
`CADerivationHandler`. But CADerivationHandler assumes CA semantics
(content-addressed hash), and the daemon doesn't know the output path
either → `$out` empty → `sh: can't create : nonexistent directory`.

### 2. Send empty paths, let daemon resolve (DIDN'T WORK)
Sent `BuildDerivationRequest` with empty output paths in the
`BasicDerivation`, relying on the daemon to resolve placeholders using
registered realisations. The Nix daemon **does not** resolve deferred
derivations during `BuildDerivation` — it just uses the output paths
from the `BasicDerivation`. Empty path → `$out=""` → builder fails.

### 3. Pre-compute hash via _resolve_deferred_outputs (HASH MISMATCH)
Used `_resolve_deferred_outputs` from the old `derivation_resolution`
module. This calls `_hash_derivation_modulo()` which calls
`_unparse_basic_derivation()` — produces an ATerm WITHOUT `input_drvs`
(since `BasicDerivation` has no such field). But the daemon reads the
`.drv` file which HAS `input_drvs`. The daemon's `hashDerivationModulo`
replaces `input_drvs` with modulo values before hashing, while
`_unparse_basic_derivation` just omits them entirely. These produce
different hashes → `OUTPUT_REJECTED`.

### 4. Hash via Derivation.serialize() (HASH MISMATCH — different direction)
Took the parsed `Derivation`, rewrote env/args with resolved paths,
called `Derivation.serialize()` which includes `input_drvs` as raw
store path references. Hashed the full ATerm. But the daemon's
`hashDerivationModulo` replaces `input_drvs` with modulo hash values
BEFORE hashing — not raw store paths. Different hash → wrong output path.

### 5. Clear input_drvs, serialize Derivation (WORKS)
Same as approach 3 but uses the actual `Derivation.serialize()` (not
`_unparse_basic_derivation`) after clearing `input_drvs` and
`dynamic_input_drvs`. It gives the hash of the derivation that Nix's
`tryResolve` makes: that one names its inputs in `inputSrcs` alone, as real
store paths, and has no `inputDrvs`.
