# Fixed-output input fetch

A builder that pynixd launched in a cloud region can download a large
fixed-output input from its upstream faster than pynixd can push it. This
page says when the builder fetches an input itself, and what happens when the
fetch fails.

## Why

A fresh `aws-arm-big` builder in eu-north-1 needs 20.7 GB of inputs for
Domicile's Chromium engine. 15.2 GB of those are not on `cache.nixos.org`, so
its substituters do not give them. 11.3 GB are fixed-output fetches: the
Chromium source and about 160 DEPS. pynixd pushed them from dynhetz at about
9 MB/s, about 30 minutes, which is twice the 14-minute compile
(`research/impure-cache.md`, 2026-12-21).

## Use

The pool sets the threshold, in NAR bytes:

```json
{"name": "aws-arm-big", "fetch_fixed_inputs_from": 67108864}
```

Each builder the pool launches gets the value as
`StoreSpecBase.fetch_fixed_inputs_from`. `None`, the default, turns the fetch
off. A static store can set it in its own spec.

## How it works

`RemoteBuild.prepare_build` asks the builder's substituters first. For a
store with the setting, `pynixd/input_fetch.py` then runs before the push:

1. **Candidates.** From the closure of the paths the builder still lacks, take
   each path at least the threshold big, with a `fixed:` content address. A
   `text:` path (a `.drv`, `toFile`) and an input-addressed path are never
   candidates.
2. **Plan.** Find a derivation in the local store that is fixed-output and
   gives that path: the recorded deriver first, then each one that
   `queryValidDerivers` names. The recorded deriver is only the first
   derivation that made the path. A new evaluation makes other `.drv` files
   with the same output, and a collection can delete the first one. On
   dynhetz, 86 of the 90 recorded derivers of Domicile's large inputs were
   gone. Skip a derivation for a platform the builder does not build: a fixed
   output is the same on every platform, so an `x86_64-linux` evaluation's
   `.drv` gives the path too. Resolve the derivation as `EnsureDerivedPathGoal` does, with the
   static output paths of its input derivations. An input derivation that is
   missing or content-addressed drops the candidate. One log line,
   `fixed_input_fetch_planned`, counts the candidates and the fetches.
3. **Inputs.** Root the fetchers' inputs (`curl`, the builder script) on the
   build's connection, then put on the builder the ones it lacks: its
   substituters first, then a push. An input that neither side holds drops its
   fetch.
4. **Fetch.** Send each fetch as a `BuildDerivation` on a transfer connection
   of its own, all at once. A fetch takes its connection after every input is
   on the builder, so no fetch holds one connection and waits for another.
   The transfer connection count caps how many run at a time.
5. **Push.** The push runs as before. Its validity check skips what the
   builder fetched, and sends what a failed or dropped fetch left. An error
   in any step above, an unexpected one included, leaves every path to the
   push. It never fails the build.

The build log gets one line: `pynixd: <store> fetched N fixed-output inputs,
X GB`.

## Trust

The builder's Nix checks the output hash that the derivation fixes, as it does
for any fixed-output build. The content is the same as a push would send. The
fetch needs the builder's network to reach the upstream, which a fixed-output
build has in the sandbox.

## Limits

- A fetch does not recurse. The fetcher's own inputs come from the builder's
  substituters or from a push, not from another fetch.
- Some derivation of the path must be in pynixd's local store. A path that
  arrived by substitution, with no evaluation since that made its `.drv`, is
  pushed.
- An upstream that is down or rate-limits fails the fetch. The push then sends
  the path, so the build is slower but does not fail.

## Metrics

| metric | labels |
| --- | --- |
| `pynixd_fixed_input_fetches_total` | `store_id`, `result`: `fetched`, `failed`, `dropped` |
| `pynixd_fixed_input_fetched_nar_bytes_total` | `store_id` |
