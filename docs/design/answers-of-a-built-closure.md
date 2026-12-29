# Answers of a built content-addressed closure

Status: built, third version, 2026-12-29. For nixidae/nixidae#2420.

A client asks for a content-addressed derivation that is built. pynixd resolved the whole closure below it again, with one
goal for each derivation, before it answered. This page gives a request one walk that finds what is built, as Nix's own
client does.

## Problem

Measured on 29 December 2026 on a 16-core build machine:

| request | derivations to resolve | through the goals | the walk alone, on the same files |
| --- | --- | --- | --- |
| `infisical-0.167.6`, built, builds turned off | 2,354 | 25 to 28 s, 23 s of processor time | 1.1 s |
| `checks-sg1`, built | 3,072 | 53 to 128 s, with its builds | 3.8 s |
| `dynatron-roles-check`, built | 583 | not measured alone | 0.5 s |

The walk gives the output path that the goals gave. While a request went through the goals, it filled the pool of 40
worker threads, and other clients waited. Between 04:23 and 08:10, nothing was being built during 1,142 s of the slow
requests. 945 s of that belong to requests of these kinds.

## Cause

Since Nix 2.35 a realisation is kept under the path of the **resolved** derivation: each input replaced by its output path.
pynixd does that too (nixidae/nixidae#1892). Two places looked under the original path only:

1. `_resolution_finds_every_drv` asks whether the client can resolve a derivation. For a dynamic input it wants the
   realisation of the producer, under the producer's own path. A content-addressed producer with an input has none there. So the
   answer was no, and `_already_realised` was not asked, also for a derivation with a realisation of its own.
2. `_already_realised` asks for the derivation's own path. Nearly none of the derivations above has a row there.

So each goal went on to its inputs, then resolved, wrote the resolved `.drv`, and found the realisation in the early cut-off.

## What exists

- `_try_realise_the_resolved_one` looks under the resolved path, after all inputs have a goal. It is the right question at
  the wrong time. It stays, for what a build of this request made.
- `resolve_derivation` resolves one derivation. The walk uses it.
- `Known` and `HASHES` keep hashes of derivations, not realisations. `PARSED` keeps only files over 64 KiB.
- `CoalescedReads` puts all realisations that are asked for at the same time in one query. So the walk needs no batch call.

## Design

`goals/built.py` has the class `BuiltOutputs`. Each `GoalEngine` has one, so it lives as long as one request.

**The rule is the client's** (`deepQueryPartialDerivationOutput`, `outputs-query.cc`). For one output of one derivation:

1. The derivation names the path: that is the answer.
2. Each input has an answer: the realisation under the resolved path.
3. An input has no realisation: the derivation does not resolve, and the client asks under its **original** path. So does the walk.
   A cache can give a derivation whose inputs nobody built here.
4. A `.drv` on the way is missing: the client stops with an error, so nothing above has an answer. A produced `.drv` must also
   be valid in the database. The goal then realises the inputs, which makes the `.drv` again (nixidae/nixidae#1245).

An output path that is gone does not end the walk: resolving needs only its name. The goal checks the path of its own output, and
asks the substituters for one that is gone.

**One rule more for the goal's own output.** When the derivation resolves and has a row only under its original path, the goal takes that
row, as Nix's daemon does (`checkPathValidity`) and as the goals did. A client that asks for this derivation reads the path in
the answer. A client that asks for one above it finds nothing there, so the walk never uses such a row for an input. The row is not
copied to the resolved path: when an input has changed since, the copy would be false.

**Produced `.drv` files are rooted.** The client reads them after the request, and nothing refers to them. The goals rooted them as
they made them (nixidae/nixidae#1636). The walk roots each one, and then asks whether it is valid. A collection between the two
would take it in the other order.

**It goes in rounds, not by recursion.** A round reads the new `.drv` files, on one worker thread in turns of 0.1 s. Then it resolves the
derivations whose inputs all have an answer. Then it asks for their realisations, all at once. There are as many rounds as the
closure is deep.

**What it remembers, for the request: both kinds of answer.** Input goals start from the top down, so with no memory of "not built" a chain
of 2,000 with nothing built at its end costs 2,000 walks. A build of the request can make "not built" wrong. The goal then goes on to
its inputs and finds the output in the early cut-off, as before.

**What a goal makes can void the memory** (`BuiltOutputs.note`):

- **Another path than the remembered one** empties it. The old output was gone, and the new build differs. What was resolved with the
  old path is not what the client resolves now.
- **The first path of an input that made a derivation unresolvable** empties it too, when that derivation was answered by rule 3. It resolves
  now, so the client looks elsewhere. Any other first path keeps the memory, as each build of a closure ends with one.
- **A `.drv` that was missing** drops the answers that failed for a missing `.drv`, and keeps the rest. What the `.drv` makes can still
  be there, and then nothing builds it again.

A walk that runs at that moment ends with the old memory, so its goal can still answer from it.

**The goal.** `_what_is_built` asks `BuiltOutputs.find` in the place of the two questions, when no wanted output has a path in the derivation. An answer ends the
goal, with the realisation under the original id.

**Only with realisations keyed by path.** A Nix 2.34 store keys them by the hash of the original derivation, and its client asks there.
Both old questions are right for it, and stay.

**A check or a repair** asks nothing.

## Waits

- One lock for each request lets one walk run at a time. Goals that start together share the work of the first. A walk waits for no goal, so
  the lock cannot close a circle.
- A question for a realisation can bring one in from the seed store, with its path. The other goals of that request wait for it. The walk sets no
  limit on how many come at once, and the goals before it set none.
- The walk resolves on the event loop, one derivation at a time, and a large one on a worker thread. On the closures above, the loop
  waited at most 58 ms, in a process that did nothing else.

## What a client sees

The line `resolved derivation: 'A' -> 'B'...` does not come for a derivation that is built. Nix's daemon writes it for each one, as it
resolves with goals. This is a `NIX-DEVIATION`: the line says what will be built, and nothing will.

## Limits

- Each request resolves everything below once: about 1 s for 2,000 derivations. A memory across requests can come later, with
  its own measurement.
- `QueryMissing` still looks under the original path only. So it can announce builds that then do not run.
- Rows that lead in a circle give no answer. No build makes them, and a trusted client could register them.

## Seen from outside

The step `find what is built` of the goal's span. The counter `pynixd_built_outputs_total{result}` counts the goals that ask, with `resolved` and `original`
for an answer, and `none` for a goal that goes on to its inputs.

## Tests

- `tests/unit/test_built_outputs.py`: each rule alone, a store that fails and a request that ends in the middle of a walk, a chain of 2,000, a derivation with 2,000 inputs, the number of reads, and 150 random
  closures against the client's algorithm written down with recursion.
- `tests/functional/test_ca_ops.py`: Nix's client asks for a built closure again with builds turned off. No derivation is resolved again, and the
  evaluator reads the output. The tests of nixidae/nixidae#1245 and nixidae/nixidae#1636 stay as they were.

## Findings of the reviews

One review of the first version, before the code. Taken: root the produced `.drv` files, rule 3, the memory of "not built", the empty
memory after another path, and no answer from an original row for an input. Its claim about the seed store led to the store's own methods in the place of a new
query. The random closures then found two faults in the code: an impure derivation answered from an old row, and rows in a circle.

One review of the code. Taken: a missing `.drv` below 300 derivations went past the depth of Python's stack, a built output was built again
after its `.drv` was made again, an answer by rule 3 stayed after its input was built, and a produced `.drv` whose outputs had an answer already was
not rooted.
