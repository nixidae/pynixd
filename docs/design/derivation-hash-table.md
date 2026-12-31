# The hashes of derivations in the store database

Status: built, sixth version, 2026-12-29. For nixidae/nixidae#2371. It is one of the two tables that nixidae/nixidae#2374 decided.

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

Builds pay for it too. Two and a half minutes after a hand-over on 2026-12-29, one request for 159 derivations took 53 s. Its goals computed these hashes file by file, and held 39 of the 40 worker threads for it. Up to 1,525 calls of all clients waited for one.

The cause, read in the code and measured by the replay: a new process starts with an empty memory, also after a live hand-over. A memory that is full has the
same effect without a start. nixidae/nixidae#2399 gave the second memory as much room as the first.

## What exists

- `memo.py` `Memo`, with `HASHES` and `DEFERRED`: bounded, shared by all clients. It ends with the process.
- `drv_walk.fill`: one walk on a worker thread that fills both, for a store with files on disk. A bucket store, and every caller of `output_hashes` but the registration, reads
  one file after the other instead.
- `parse_store_drv` and `load_drv_file`: every text of a `.drv` in the store passes one of them.
- `LocalStoreDB._loops`: the loops that write what was collected in memory, such as `PathUse` for the last-used times. The new rows get a loop of their own, every 5 s.
- `LocalStoreDB.fetchall`: a read on a connection of the pool. The one who asks can leave at any time.
- `sync_session`: a connection of its own for a worker thread, which takes none of the pool.
- Nix keeps the hashes in memory only, for one connection (`derivation/masked.cc:18` in 2.36).

## Options

| option | cost | gain |
| --- | --- | --- |
| Nothing | the wait above after each start | the simplest |
| Give the memory to the next process in a hand-over | a new message, and a rule for older versions | not after a reboot or a crash |
| A file, written at the end and read at the start | a crash loses it. Replicas cannot share it | 0.6 s to read all |
| The table, read whole at the start | about 130 MB of memory that stays, for hashes that are mostly not asked for. What the memory drops after a day is lost | no read later |
| **The table, asked when the memory lacks an answer** | a schema step, a write for each new `.drv`, and a read for each gap | after each kind of start, after a day without use, and for replicas |

The maintainer chose the table on 2026-12-28.

## Design

### Only proved answers stay in the memory

The name of a `.drv` is a hash of its text and of its references, and the references are the inputs that the text names. So pynixd can compute the name from the bytes it
read. Where they agree, the text is *proved*. An answer is proved when its text is, and the answers of all its inputs are. A fixed output needs no inputs, as its hash does
not read them.

- **The proof runs for each read of a path** (`drv_parser._with_proof`). Large derivations are kept by their text (`drv_parser.PARSED`), so the kept object can stand for two paths. Each read gets a copy, and the mark goes on the copy.
- **Only a proved answer goes into the memory** (`Memo.get_or_find`). A request keeps each answer that it found in a table of its own, `drv_hash.Known`, until it ends. An answer that is not proved ends there. Requests that waited for the
  same answer at that moment get it too.
- **So the memory and the table depend on nothing that can change**: not on what an administrator puts in place of a file, not on a damaged disk, not on a repair, not on the order of the writes. Two answers for one path are always the
  same. An id never names two paths (nixidae/nixidae#2374), and a path that comes back has the same text.
- **A missing input proves nothing.** It can come back with an output that nobody knows before its build.
- Few answers are not proved: 5 of 6,000 files did not fit, and those I looked at are derivations that another build made. What is above such a file is read again for each add.

### The table and the write

`PynixdDrvHash`, in an additive schema step, the same on both engines:

| column | holds |
| --- | --- |
| `drvId`, the primary key | `ValidPaths.id` of the `.drv` |
| `version` | the version of pynixd's code for these hashes |
| `deferred` | whether an output below is unknown until it is built (`DEFERRED`) |
| `hash` | 32 bytes. All outputs of a derivation have the same one |
| `outputs` | their names, as one JSON list in plain ASCII, so each name that a `.drv` can hold comes back the same |

A text with two fixed outputs has two hashes. Registration refuses it, so it gets no row.

One object of `LocalStoreDB`, `drv_hashes` (`drv_hash_table.DrvHashTable`), has the table, the set of paths to write, and the time before which it does not ask. Without pynixd's tables, or with a database that pynixd only reads, it writes nothing.

1. After the commit of a registration, the paths in its `Known` go in the set, and its own. The same for each answer of `Store.output_hashes`, as a client that builds derivations which are valid already adds none. The answers stay in the memory, which has the proved ones alone. The set holds at most 100,000 paths. More are left out: a missing row costs a parse.
2. Each round of the flush loop comes after the last-used times, whether or not those had work. It takes 2,000 paths of the set, and asks which of them have no row of this `version`. This is a read, so that the write lock does not wait for
   cold pages. A path that has a row, or is gone, leaves the set.
3. It writes the others, 200 rows in each transaction, and takes the next 2,000 paths. After 1 s it ends. The set keeps the order of the walks, inputs first, which is nearly the order of the ids. So one transaction changes few pages. Each row is made from what the memory holds at that moment. A path that lacks one of the two answers there gets none.
   On PostgreSQL the statement locks the row of `ValidPaths` (`FOR KEY SHARE`), or a path that is deleted at that moment would refuse all 200.
4. A commit takes its paths out of the set. After an error the round ends, and the next one tries again. No value of a row can be one that the database refuses.
5. A clean stop goes on for 10 s in place of 1. That is enough for about 70,000 rows on a loaded host: a rebuild often evaluates a system right before it restarts pynixd.

### The read

pynixd asks for all inputs of a derivation in one statement, before it reads the first of their files, and only for those that the memory lacks. The statement does not go down, so it needs no rule for what lies below. What the database answers goes into the
memory.

- **A store with files on disk** asks in the walk, for a registration and for each caller of `Store.output_hashes`, on the walk's worker thread (`DrvHashTable.asking`). Each turn of 0.1 s that has a question opens one connection for itself, and closes it at its end. A walk that went back to the event loop for each question would lose its turn each time,
  and wait 0.1 s for each other walk.
- **A bucket store asks on a connection of the pool** (`Known.ask`). It gains the most: each gap there reads an object.
- **A question has 5 s, and after one that failed the store asks no more for 60 s.** On the pool, `anyio.fail_after` ends it. The wait for a connection of the pool does not count, as a full pool is no failure. In a thread, SQLite waits 5 s for a lock. PostgreSQL has 5 s for the connection to each
  address, and 5 s for the statement.
- **What no limit ends:** a disk that hangs under SQLite, on the pool too, as an interrupt does not end a read in the kernel. In a thread also a server process that is stopped (nixidae/nixidae#2400), and the lookup of the server's name. The walk then waits, and the adds with unknown inputs behind it. Such an add reads files on the same disk, or
  registers in the same database, so it waits without the table too.
- **An overlay** asks its own database alone, as ids of the lower one mean other paths. A path of the lower store has no row.
- Any error of the database, and a row that does not parse, means "nothing known".

**What changes for a client: a damaged input is not found by the add above it.** Today, an add reads each input whose hash is not in the memory. When the file is damaged or gone, the add is refused. With a row, pynixd knows the hash of the true
text and opens no file. The add passes, and its output paths are right. The build that needs the input fails, as it does today when the hash is in the memory. Nix does the same for the length of one connection.

The reverse is possible too. A trusted client puts another text at the path of a `.drv` that has a row, and a client evaluates from that file. pynixd then refuses the `.drv` above it, with "incorrect output", for as long as the path is valid. Today that ends
with a restart, or after a day without use. The way out is to delete the path, or to repair it.

**Numbers.**

| number | reason | whom it can hurt |
| --- | --- | --- |
| 200 rows in a transaction | as for the last-used times. 7.2 us a row, so 1.5 ms with the write lock | another writer, 1.5 ms. The longest one measured took 74 ms on a loaded disk |
| 2,000 paths in a question, 1 s for a round | a closure of 50,000 needs four to eight rounds | the last-used times of the next round, by 1 s and the statement that is running then |
| 10 s at a clean stop | 16,645 rows take 1.3 to 2.4 s | the stop, by 10 s and the statement that is running then |
| 100,000 paths in the set | twice the largest closure seen. 10 MB | rows are missing after it. The next add above them brings them again |
| 5 s for a question, then 60 s without | far above the 1.2 ms of the largest one | one add, 5 s, in an outage in which nothing can be registered anyway |

**Measured with the built code** on 2026-12-29: a NixOS system with 16,894 `.drv` files below it, 180,333 in the database, a host load of 11, SQLite.

| | |
| --- | --- |
| the walk, with no table | 9.9 s, 16,645 files read |
| the walk, with a table that has no row | 6.7 s, the same files. The difference is the load of the host and the page cache |
| the walk, with the rows | 1 ms, no file read |
| the write of the 16,645 rows, all of it | 1.3 s to 2.4 s, and 3.3 MB of log. In a random order 6.7 MB |

**Measured before**, on a copy of a real store database with 267,029 `.drv` rows, and on 6,000 real files, on a machine under load.

| | |
| --- | --- |
| the proof for one file, median | 26 us, beside 225 us to parse it |
| write | 7.2 us a row |
| the table for all of them | 13.7 MB |
| the read, everything known: one question for 233 inputs | 0.6 to 1.2 ms, and 0.22 ms to open and close a connection |
| the read, nothing known: 20,862 questions for the 50,911 below, in a thread | 113 to 138 ms, beside a walk of 35 s |

Not measured: PostgreSQL, and a cold disk.

**Where the full price stays:** the first add of each closure after the upgrade, after a new `version`, and after a move to PostgreSQL. Also for a relay, which keeps the hashes in memory only. In a bucket, a build with no add writes no row: it asks for the hashes and not for `deferred`.

**No background fill.** To fill the table for all files would take about two minutes of processor time, once. But most of them are never asked for again. An operator who wants it filled can evaluate the systems in question once.

## Owners

| thing | who makes it | who changes it | who ends it |
| --- | --- | --- | --- |
| a row | the write | a write with another `version` | the hourly prune on SQLite, the foreign key on PostgreSQL |
| the set of paths to write | a registration after its commit, a caller of `Store.output_hashes` | the event loop alone | a commit takes its paths out. A crash loses it |
| an entry of the two memories | the walk, a caller of `output_hashes`, a registration after its commit, or an answer of the table. Only a proved answer | nobody | room, or a day without use. A registration also forgets it |
| `Known` | one request | that request alone | the end of that request |
| "do not ask before" | a question that failed | the next one that fails | its time |

## Waits

| Who waits, for what | What ends it | The other side is cancelled | It raises or dies | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- | --- | --- |
| An add to a bucket or a build from one, for a question | the answer | nobody else can cancel it | "nothing known": the files | 5 s, then "nothing known", and 60 s with no question. A hanging disk under SQLite: no limit | the pool closes the connection, as for each other read |
| The walk of an add or a build, for a question | the answer | nobody else can cancel it | "nothing known": the files | 5 s for a lock, a connection and a statement. A hanging disk and a stopped server process: no limit, see above | it leaves at the end of the turn, as before. The thread closes its connection |
| Another add with unknown inputs, for the walk's lock | a turn of 0.1 s, and one question | as before | as before | the row above | as before |
| The write, for the database's write lock | the other writer commits | its rollback frees the lock | the kernel frees the lock of a dead process | SQLite: 30 s, then an error, and the paths stay. PostgreSQL has no limit yet (nixidae/nixidae#2400) | nothing is written, and the paths stay |
| The last-used times, for the write of the round before | 1 s, and one statement | - | the round ends | the 30 s above | - |
| `close`, for the last write | all is written, or 10 s and one statement | - | logged, and the close goes on | the 30 s above | the process ends. The set is lost |

**When the program stops in the middle of a write,** some rows are there and some are not. Each one is true by itself. The next walk parses what is missing and adds it.

## Harm to others

- **One client** can add many `.drv` files. Each one is a row of about 50 bytes, less than its row in `ValidPaths`.
- **A client whose text pynixd refuses** changes nothing: only a path that is valid gets a row, and there is no switch that a bad text could turn off.
- **A client that leaves and comes back** starts no work of its own: a question on the pool ends with the client, and the walk with its turn.
- **A trusted client** that replaces a file gets no row for the new text. If the path had a row or an entry in the memory, pynixd answers for the text that the path's name stands for, and Nix would answer for the file.
- **Whoever can write the database** can write a wrong row. That is root on the store, who can write Nix's tables too.

## Seen from outside

- `pynixd_drv_hash_rows_total` by `result`: `read`, `missing`, `written`, `failed`. The log line `drv_hash_table_failed` says that the store asks no more for 60 s, and why. `drv_hash_rows_not_written` is a round that failed.
- `drv_not_its_path`: a log line, once for each path and for the first 1,000, for a text that is not the one its path stands for. Each add above it reads the files between again.
- `pynixd_drv_hash_memo_filled_total` counts files that a walk read. After a start with a good table it stays near zero. Today, some hours after a start, it was 69,195.

## Upgrade

- **The step is additive.** An older pynixd ignores the table, also beside a newer one in a hand-over. The large step of nixidae/nixidae#2374 keeps the table as it is.
- **A process that only reads the database** uses none of pynixd's tables until a newer pynixd made this one. That is so for each additive step.
- **An older pynixd or Nix that deletes a path** leaves its row. The prune takes it.
- **A change of pynixd's hash code** changes `version`. A row of another version does not count, and the next write replaces it. So after a way back the older pynixd fills the table again for itself. In a hand-over between two
  versions, both can replace rows of the other, for as long as both add derivations. A test holds a set of known hashes, so that a change of the code without a new version fails.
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
| layers of two `.drv` files each, above one that does not fit, or with a memory that has no room: each file is read once for each question | `Known` |
| two large `.drv` files with one text and one name, at two paths: only the one that fits is proved | the proof for each read |
| a `.drv` that a build made, and one above it: no row, right answers | the proof of the inputs |
| an input with a row whose file is replaced, damaged or gone: the add passes with the right output path | (holds the deviation) |
| a missing, a damaged and an unreadable input with no row and not in the memory: the same refusals and messages as today | (holds the rule) |
| a path is deleted during the write of 200 rows on PostgreSQL: the others are there | the lock on the parent rows |
| output names with quotes, line ends, a NUL and bytes that are no UTF-8 come back the same | the JSON list in ASCII |
| a write fails in its third transaction: the next round completes the set | taking the paths out only after a commit |
| rows with no last-used time to write are written. A round has an end, and the rounds together write all, in the order of the walk | the part of its own in each round; the order |
| a clean stop writes the whole set | its own limit |
| a row of another version does not count, and is replaced | the comparison of versions |
| a client that leaves during a question, 30 times: no connection stays | (holds the rule) |
| the database refuses ten adds in a line: one question for all, and questions come again after 60 s. It does not answer ten at once: they end together | the limit, and the 60 s |
| the hashes of known derivations of each kind with this `version` | the number of the version |
| a row with no list of names in it | the check of the row |

Each part was broken in a copy, 22 of them, and a test failed each time. The median time to add a `.drv` was not measured again: an add whose inputs are known puts their paths in a set, and does nothing else for the table.

## Findings

Two fresh reviews of the first version, one by the owner of the schema, and fresh ones of the second to the fifth, and of the code. The tables are on nixidae/nixidae#2371.

## Open

Nothing. These ways were refused:

- **A connection of its own for each question of a caller that does not walk** (the fourth version). A bucket store would open one for each derivation.
- **The walk hands each question to the event loop, and stops asking after 100 with no answer** (the fifth version). In a simulation, one other walk made 1 s of work take 12 s instead of 2. The stop did not bound the questions, as one old input with a row starts the count again, and it
  stopped right above an old closure with rows.
- **`Cooldown` for the 60 s** (the fourth version). It doubles with each failure: ten questions that fail at once turn the table off for half an hour.
- **A row only for a path with a content address in the database, and only above rows of all its inputs** (the first version). An answer can be older than what the database says: a wrong one
  that is still in memory would pass after a repair. The database also does not know the inputs of a `.drv`, only its references, and a hole would never fill.
- **A column with `ValidPaths.hash`, and an empty table when an administrator replaces a `.drv`** (rule 6 of nixidae/nixidae#2374). A second process could write an older answer after the emptying.
- **To compare once more with the files before pynixd refuses a derivation.** With the proof, only a fault in pynixd's hash code can make a wrong row, and `version` is for that.
- **One query that goes down through everything unknown** (the second version). It took 616 ms for one closure, needed places for two threads, and a `.drv` with a floating output asked through its whole closure for one
  file.
- **To mark answers that are not proved**, in a set beside the memories (the second version) or in one memory for both answers (the third). With only proved answers there is nothing to mark.
- **To read files in parallel.** Measured: no faster, as Python parses one at a time.
