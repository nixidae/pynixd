# The hashes of derivations in the store database

Status: proposed, fourth version, 2026-12-28. Nothing of it is built. For nixidae/nixidae#2371. It is one of the two tables that nixidae/nixidae#2374 decided.

After each start, pynixd reads and parses every derivation below the first one that a client adds. It forgot their hashes with the old
process. This page keeps them in a table of the store database, behind the memory that pynixd has for them. pynixd stores a hash only when it has proved that the
text it read is the one that the path's name stands for. Such a row is true for ever.

## Problem

To check the output paths of a new `.drv`, pynixd needs a hash of each input `.drv` (`hashDerivationModulo`). That hash needs the hashes of
the inputs below, down to the bottom. pynixd keeps each answer in memory (`drv_hash.HASHES`, `DEFERRED`).

Measured on 2026-12-28 on a 16-core build machine that others used at the same time:

- 30 minutes after a start, one `manifest.json.drv` waited 20.1 s for its registration. 50,912 `.drv` files lie below it.
- The same walk again with nothing known, on the same files: 37,817 files read, 34.6 s. Of it 17.1 s were processor time, and 9.2 s the walk's own pauses. With everything known: 0.00 s.
- The next `.drv` with as many inputs, 14 minutes later: 0.5 s. **That is the target after a start.**

While the walk runs, another `.drv` with unknown inputs waits behind it, in turns of 0.1 s (`drv_walk._WALKING`).

The cause, read in the code and measured by the replay: a new process starts with an empty memory, also after a live hand-over. A memory that is full has the
same effect without a start. nixidae/nixidae#2399 gave the second memory as much room as the first.

## What exists

- `memo.py` `Memo`, with `HASHES` and `DEFERRED`: bounded, shared by all clients. It ends with the process.
- `drv_walk.fill`: one walk on a worker thread that fills both, for a store with files on disk. A bucket store, and every caller of `output_hashes` but the registration, reads
  one file after the other instead.
- `parse_store_drv` and `load_drv_file`: every text of a `.drv` in the store passes one of them.
- `LocalStoreDB.flush_loop`: every 5 s it writes the last-used times that were collected in memory. The new rows go with it.
- `sync_session`: a connection of its own for a worker thread, which takes none of the shared ones.
- Nix keeps the hashes in memory only, for one connection (`derivation/masked.cc:18` in 2.36).

## Options

| option | cost | gain |
| --- | --- | --- |
| Nothing | the wait above after each start | the simplest |
| Give the memory to the next process in a hand-over | a new message, and a rule for older versions | not after a reboot or a crash |
| A file, written at the end and read at the start | a crash loses it. Replicas cannot share it | 0.6 s to read all |
| **A table** | a schema step, and a write for each new `.drv` | after each kind of start, and for replicas |

The maintainer chose the table on 2026-12-28.

## Design

**The table** `PynixdDrvHash`, in an additive schema step:

| column | holds |
| --- | --- |
| `drvId`, the primary key | `ValidPaths.id` of the `.drv` |
| `version` | the version of pynixd's code for these hashes |
| `deferred` | whether an output below is unknown until it is built (`DEFERRED`) |
| `outputs`, `hashes` | the name of each output, and its hash as 32 bytes (`HASHES`) |

The names and the hashes are each one JSON list in the same order, so a name may hold any character that the database takes.

**The proof.** The name of a `.drv` is a hash of its text and of its references, and the references are the inputs that the text names. So pynixd can compute the name from the bytes it
read. Where they agree, the text is *proved*. An answer is proved when its text is, and the answers of all its inputs are. A fixed output needs no inputs, as its hash does
not read them.

- **The proof runs for each read of a path**, on the bytes, the whole path and the store's directory. Its result goes with the derivation that this read returns. pynixd keeps large derivations by their text and their
  name without the hash (`drv_parser.PARSED`), so the kept object can stand for two paths. Each read gets a copy, and the mark goes on the copy.
- **Only a proved answer stays in the memory.** Today each answer does. An answer that is not proved is used by the request that computed it, which keeps it in a table of its own until it ends. So a wrong answer ends with its request, and
  goes neither into the memory nor into the database.
- **So the memory and the table depend on nothing that can change**: not on what an administrator puts in place of a file, not on a damaged disk, not on a repair, not on what a second process remembers, not on the order of
  the writes. Two answers for one path are always the same, so it does not matter which one arrives last. The two memories, `HASHES` and `DEFERRED`, stay as they are. An id never names two paths
  (nixidae/nixidae#2374), and a path that comes back has the same text.
- **A missing input proves nothing.** Today `has_deferred_input` remembers "not deferred" for a derivation above a missing one, also when that one comes back with an unknown output. With this rule it remembers nothing there.
- Few answers are not proved: 5 of 6,000 files did not fit, and those I looked at are derivations that another build made. On the whole machine 34 of 268,260 `.drv` files have a deriver, and no other `.drv` uses
  one of them. What is above such a file is read again for each add.

**Read.** The walk asks for the inputs of one derivation at a time: first the memory, then the table for those that the memory lacks, then the files for the rest. Each file that it parses gives the next inputs to ask for.

- One statement looks up a list of paths. It does not descend, so it has no rule for what lies below.
- On disk this happens on the walk's worker thread, in its turns of 0.1 s, with the connection of `sync_session`. A bucket store, and every other caller of `output_hashes`, asks the same way before it
  reads a file (`input_hashes`), on a worker thread and with the same kind of connection. These threads come from the database's own limiter, so lookups that hang take no thread from others.
- Today a caller hands in a function that reads one derivation. It becomes a small object with two methods, read and look up, which the store makes. An overlay looks up in its own database alone, as ids of the
  lower one mean other paths.
- Any error of the database, and a row that does not parse, means "nothing known". After an error the store asks its table no more for 60 s, so that many adds in a line do not each wait for it. `Cooldown` (`pynixd/cooldown.py`) does this already, and moves down into `pynixd_store`.

**Write.**

1. A path whose two answers are both in the memory goes in a set, once the path is valid. The answers themselves stay in the memory.
2. The loop that writes the last-used times takes the paths, sorts them by id, and leaves out those that have a row of this `version` or a higher one. This is a read, so that the write lock does not wait for cold
   pages. It gives its connection back before the next step.
3. It then writes 200 rows in one transaction, with a pause of 0.1 s before the next, as the prune does. The rows take their id from `ValidPaths` in the same statement. Each row is made from what the memory holds at
   that moment, and that is proved. A path that is gone, or that lacks one of the two answers there, gets none. On PostgreSQL the statement locks the rows of `ValidPaths` that it reads (`FOR KEY SHARE`), or a path that is
   deleted at that moment would refuse all 200.
4. An output whose name is no valid text for the database gets no row. A row that the database refuses for another reason than a lock or a lost connection leaves the set, with a
   warning, so that it cannot hold up the others.

With `drv_hash_memo_bytes = 0` nothing stays in the memory, so nothing is written.

**Numbers.**

| number | reason | whom it can hurt |
| --- | --- | --- |
| 200 rows, then 0.1 s | as for the last-used times and the prune. 7.2 us a row, so 1.5 ms with the write lock | another writer, 1.5 ms. The longest one measured took 74 ms on a loaded disk |
| 5 s for a lookup on PostgreSQL: to connect, for the statement, and for a lost network | far above the 1.2 ms of the largest one. `sync_session` sets none of the three today. nixidae/nixidae#2400 sets the limits against a silent server, in one place, and step 3 uses them | the walk of that client, and the ones behind it, once. When the database does not answer for 5 s, nothing can be registered anyway |
| 5 s for a lookup on SQLite that waits for a lock | `busy_timeout`, as today | the same. A slow disk has no limit, as for each other read of the store |
| 60 s without lookups after an error | an outage costs one add 5 s, and not each | adds in that time cost what they cost today |

**Steps.** 1. The proof, and only proved answers in the memory. 2. The table and the write. 3. The read, for all callers. Each is safe alone. Step 3 gives the gain. No step changes which add is refused, nor the
message: `has_deferred_input` and `output_hashes` stay two questions, asked in the same order.

**Measured** on a copy of a real store database with 267,029 `.drv` rows, and on 6,000 real files, on a machine under load.

| | |
| --- | --- |
| the proof for one file, median | 26 us, beside 225 us to parse it |
| write | 7.2 us a row |
| the table for all of them | 12.9 MB |
| the read, everything known: one lookup of 233 inputs | 0.6 to 1.2 ms, and 0.22 ms to open and close a connection |
| the read, nothing known: 20,862 lookups for the 50,911 below | 113 to 138 ms, beside a walk of 35 s |

Not measured: PostgreSQL, a cold disk, and the size of the log for rows that are written in the order of a walk.

**Where the full price stays:** the first add of each closure after the upgrade, after a new `version`, and after a move to PostgreSQL. Also for a relay, which keeps the hashes in memory only.

**No background fill.** To fill the table for all files would take about two minutes of processor time, once. But most of them are never asked for again. An operator who wants it filled can evaluate the systems in question once.

## Owners

| thing | who makes it | who changes it | who ends it |
| --- | --- | --- | --- |
| a row | the write | a write with a higher `version`. A lower one never writes over it | the prune on SQLite, the foreign key on PostgreSQL, as for the last-used times |
| the set of paths to write | `LocalStoreDB` | the event loop alone | a commit takes its paths out. A crash loses it |
| an entry of the two memories | the walk, a caller of `output_hashes`, or a registration after its commit. Only a proved answer | nobody | room, or a day without use. A registration also forgets it, as now |
| an answer that is not proved | the request that computed it | - | the end of that request |
| a read connection | the walk, for one turn | - | the same thread at the end of the turn, also when the client has left |

## Waits

| Who waits, for what | What ends it | The other side is cancelled | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| An add or a build, for a lookup | the answer | nobody else can cancel it | "nothing known": the files, as now | 5 s, then "nothing known" for the rest of the walk. On SQLite with a WAL a reader does not wait for a writer. Without a WAL it can wait behind a commit, up to the same 5 s | it leaves at the end of the walk's turn, as now. The thread closes its connection |
| Another add with unknown inputs, for the walk's lock | a turn of 0.1 s, as now | as now | as now | the 5 s above, once: then no lookups for 60 s | as now |
| The write, for the database's write lock | the other writer commits | its rollback frees the lock | the kernel frees the lock of a dead process | 30 s, then an error. The paths stay for the next time. With nixidae/nixidae#2364 the 30 s count the wait for a connection too | before it has the lock: nothing is written, and the paths stay. After: the transaction runs to its end (nixidae/nixidae#2364). The rows may be there while the set still has the paths, which costs one read |
| `close`, for the last write | the set is empty, or 10 transactions | - | logged, and the close goes on | the 30 s above, once. With nixidae/nixidae#2364 one limit of 30 s for the whole last write | the process ends. The set is lost |

**When the program stops in the middle of a write,** some rows are there and some are not. Each one is true by itself. The next walk parses what is missing and adds it.

## Harm to others

- **One client** can add many `.drv` files. Each one is a row of about 50 bytes, less than its row in `ValidPaths`.
- **A client whose text pynixd refuses** changes nothing: only a path that is valid gets a row, and there is no switch that a bad text could turn off.
- **A client that leaves and comes back** starts no work of its own: one walk works at a time, and it ends with its turn.
- **An odd output name** must not end the program: see point 4 of the write.
- **A trusted client** that replaces a file gets no row for the new text. If the path had a row or an entry in the memory, pynixd answers for the text that the path's name stands for, and Nix would answer for the file.
  Nix does so for one connection. pynixd does so today only until the replaced file is registered. That is a deviation. The check of an add above such a file then follows the true text.
- **Whoever can write the database** can write a wrong row. That is root on the store, who can write Nix's tables too.

## Seen from outside

- `pynixd_drv_hash_rows_total` by `result`: `read`, `written`, `unproved`, `refused`, `failed`. An unproved path also gives a log line, once.
- `pynixd_drv_hash_memo_filled_total` counts files that a walk read. After a start with a good table it stays near zero. Today, some hours after a start, it was 69,195.
- A read that fails: the client sees that its add is as slow as today.

## Upgrade

- **The step is additive.** An older pynixd ignores the table, also beside a newer one in a hand-over. The large step of nixidae/nixidae#2374 keeps the table as it is.
- **An older pynixd or Nix that deletes a path** leaves its row. The prune takes it.
- **A change of pynixd's hash code** raises `version`. Rows of another version do not count. A test holds a set of known hashes, so that a change of the code without a new version fails.
- **The way back**: start the older version. The table stays and does nothing. `DROP TABLE PynixdDrvHash` is safe at any time with pynixd stopped.
- **The move to PostgreSQL** leaves the table out (`SOURCE_IGNORED`, `NOT_MOVED` in `database_move.py`).
- **A database put back from an old copy** brings its own table back, so ids and rows fit.

## Tests

On SQLite and on PostgreSQL where the statement differs. Each must fail without the part in the second column.

| case | fails without |
| --- | --- |
| a second process reads no file for a closure that the first one added: on disk, in a bucket, and for a build with no add | the read, for each caller |
| P.drv is replaced, M.drv above it is walked, P is repaired, then the write runs: no wrong row | the proof |
| the same, in a random order of replace, repair, evict, walk and write, with a seed: every entry in the memory and every row is right | only proved answers in the memory |
| X.drv above a missing D.drv is asked for, then D comes back with a floating output: X is deferred | a missing input proves nothing |
| ten layers of two `.drv` files each, above one that does not fit: each file is read once for each add, and in a bucket once for each of the two questions, as today | the request's own table |
| two large `.drv` files with one text and one name, at two paths: only the one that fits is proved | the proof for each read |
| the same with a damaged file, and with a second process that still remembers the old answer | the proof |
| a `.drv` that a build made, and one above it: no row, right answers | the proof of the inputs |
| a replaced file whose path has a row | (holds the deviation) |
| a missing, a damaged and an unreadable input, before and after a floating one, on disk and in a bucket: the same refusals and messages as today | (holds the rule) |
| a path is deleted during the write of 200 rows on PostgreSQL: the others are there | the lock on the parent rows |
| output names with commas, quotes and line ends come back the same. One that is no valid text: the program goes on, and the other rows are there | the JSON lists, and point 4 of the write |
| a write fails in its third transaction: the next one completes the set | taking the paths out only after a commit |
| a lower version writes after a higher one, by the statement itself. A higher one replaces the row | the comparison of versions |
| a client that leaves during a lookup, 100 times in a row: no thread and no connection stays | the end of the turn |
| PostgreSQL takes the connection and never answers, with ten adds in a line: they end as today, and the 5 s come once | the limits, and the 60 s |
| a text that is refused: no row, and nothing unproved in the memory | writing before the path is valid |
| the hashes of known derivations with this `version` | the number of the version |

Before it lands: the 20 s case again with and without the table, and the median time to add a `.drv` with and without the proof and the write. The second may grow by the 26 us of the proof.
`docs/architecture/store-database.md` gets the table, and `docs/guides/upgrades.md` the way back.

## Findings

Two fresh reviews of the first version, one by the owner of the schema, and fresh ones of the second and the third version. The table is on nixidae/nixidae#2371.

## Open

Nothing. These ways were refused:

- **A row only for a path with a content address in the database, and only above rows of all its inputs** (the first version of this design). An answer can be older than what the database says: a wrong one
  that is still in memory would pass after a repair. The database also does not know the inputs of a `.drv`, only its references, and a hole would never fill.
- **A column with `ValidPaths.hash`, and an empty table when an administrator replaces a `.drv`** (rule 6 of nixidae/nixidae#2374). A second process could write an older answer after the emptying.
- **To compare once more with the files before pynixd refuses a derivation.** With the proof, only a fault in pynixd's hash code can make a wrong row, and `version` is for that.
- **One query that goes down through everything unknown** (the second version). It took 616 ms where the lookups take 113, needed places for two threads, and a `.drv` with a floating output asked through its whole closure for one
  file.
- **To mark answers that are not proved**, in a set beside the memories (the second version) or in one memory for both answers (the third). The set lost its marks too early. The one memory asked for hashes where today nobody does,
  read more objects from a bucket, and needed rules for which answer replaces which. With only proved answers there is nothing to mark.
- **To read files in parallel.** Measured: no faster, as Python parses one at a time.
