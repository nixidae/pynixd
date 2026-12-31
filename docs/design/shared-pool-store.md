# Machines of a pool share one managed store

Status (2026-12-31): designed, after four reviews. Steps 1 to 4 are built, and no pool has the option yet: it needs a database in AWS. nixidae/nixidae#2444, nixidae/nixidae#2465.

Rented machines keep large results and inputs in [a binary cache in S3](cache-in-a-bucket.md). A rule of the bucket deletes each object 30 days after
its write. This page puts a database beside that cache. The database knows each path, its size and its last use, so the machines can delete what nobody uses.

*Catalog*: the database, on PostgreSQL. *Row*: the line of `PynixdBucketNar` that names the object of a path. *Sweep*: the clean-up of an add or a delete that stopped part way.

## Wanted

By the maintainer, 2026-12-30 and 2026-12-31:

- S3 is the store beside the builders on AWS, and a PostgreSQL there manages it.
- Many machines write. No machine holds a lease. What ends up in S3 is consistent.
- Two machines may build the same thing twice.
- A machine collects garbage before it ends, one machine at a time.
- The database is Aurora. Its cold start is acceptable.
- As little work with the database as possible until the machine has finished building. Housekeeping starts when the building is finished and the transfer of the results to the client has begun. Where possible, it blocks nothing.
- When the housekeeping is done, the machine ends, unless it has new builds.
- The runs of the housekeeping are recorded, so that it does not run more often than it must.
- Stock Nix can still read the bucket.

**Consistent** means, at rest: each narinfo names an object that exists, each path that it refers to has a narinfo, and each valid path of the catalog has both.
*At rest*: nobody writes, and the sweep and the listing ran since. One checker says so (`check_shared_store`), and each fault test ends with it.
In between, a download can fail. The machine then builds the path or takes it elsewhere, as today.

## What it buys

| | today | with the catalog |
| --- | --- | --- |
| a path that is used each day | gone 30 days after its write, then written again | stays |
| a path that nobody uses | stays 30 days | goes when the space is needed |
| the size | no bound | a bound that what was used lately may pass for a time |
| a reference that goes before the path that needs it | possible: the rule looks at each object alone | not possible |
| what is in it, and why | a listing | a query |

It does not make an edit faster. An edit writes nothing here today, and one statement tomorrow, after its answer.

## What exists

| Part | Where | Here |
| --- | --- | --- |
| PostgreSQL as the database of a store, with Nix's tables | `postgres_schema.migrate`, `PostgresSession` | the catalog (`SharedCatalog`), on one connection. Not `LocalStoreDB` and its pool: it is the database of a store with a directory. New: the login and the limits below |
| The checks and the rows of a registration | `register.prepare`, `register_valid_paths` | as they are |
| A NAR that is checked while it streams | `CheckedSource` | as it is |
| Requests to S3 | `S3Bucket` | new: conditions on a PUT and a DELETE |
| A store with its NARs in a bucket | `BucketContent` | not this: it shares objects between paths and needs locks that hold |
| Last use of each path | `PynixdPathAccess`, its statement `touch` | the table. New: a statement that locks the paths first, see "Last use". `PathUse` waits, cuts and leaves out derivations |
| What a machine writes, and when | `LargeResults`, `Housekeeping` | the notes and their start as they are. New: `PoolStoreWriter`, one round for all notes |
| Reading on a machine, with limits of time | `PoolResultsStore` | as it is, at another prefix |
| Collections of a whole store | `Collector` | not this: it belongs to the local store of a pynixd, its roots and its disk |

Searched for a catalog of a shared cache: catalog, lease, last use, multi-writer, in the code, the settings and the issues. None found but the above.

### Two machines on it today

A probe on 2026-12-31: two engines, each with its own state directory, on one PostgreSQL 18 and one cache in a directory. Step 1 makes tests of it.
The first three are gaps that nixidae/nixidae#2444 names. The last two are new.

| What happens | Result |
| --- | --- |
| both add one path | good: the second waits for the lock, then finds the path valid |
| one starts while the other uploads | the start waits for the whole upload. It then logs the path as removed, although it is valid |
| one collects while the other uploads | the collection waits for the whole upload. It deletes a path that the upload refers to: roots are files of one machine |
| a delete is on its way to the bucket when its lock breaks, and another machine adds the path | **the path is valid, and its object is gone** |
| the COMMIT of a registration arrives after another machine swept that add | **the path is valid, and has no row and no object** |

So locks alone do not do it: a session can break while a request of it is still under way.

## Options

| Option | | Gain | Cost and risk |
| --- | --- | --- | --- |
| **Each machine writes the bucket and the catalog; all read the bucket as a plain cache** | chosen | reads need no database, and go on without it | the two faults above need a change of the writes |
| One machine holds a lease, the others copy to it | refused by the maintainer | no new write rules | a second copy, and a new holder each time that machine ends |
| Reads go through the catalog too | refused | the reader is known at once | a root for each reader, which must end with a dead machine; no reads without the database |
| A new small table, not Nix's tables | refused | references may point out of the store | a second collector, a second sweep, and the references are checked by nobody |
| No database: each use copies the object onto itself, which renews its age | the reserve | no server | no bound of the size, and a request for each path and use |
| Aurora DSQL | refused | no server to size | no triggers, which the tables need |

## Design

```nix
bucket = {
  url = "s3://NAME/PREFIX?region=eu-north-1";
  publish_from = 1000000000;
  inputs_from = 16000000;
  catalog = {
    host = "NAME.eu-north-1.rds.amazonaws.com";
    database = "pynixd";
    user = "pynixd";
    capacity = "200GB";
    keep_days = 3;
  };
};
```

Without `catalog`, all is as today. With it, the machines write below `store/` in place of `results/`, and read there. No rule of the bucket may delete below `store/`.
The trees of builds stay below `trees/` with their rule.

### Whole closures

The store is a Nix store, so a path needs all its references there. A machine writes the large paths that it writes today, and with them their whole closures, also what a public cache has.
S3 costs $0.023 for a GB in a month, so 200 GB cost about $4.60. In return the store needs no other cache to be of use.

### Housekeeping

Today a build waits until its large results and inputs are in the bucket. Now it answers as soon as its outputs are registered, and the machine notes the paths.

**It starts** 5 s after the last answer, when no build runs on the machine. The controller reads the results by then. Only now does the machine connect to the database, and only when [the record](#the-record-of-the-runs) says that something is due.

**In this order:** the uploads, the last use, the sweep and the collection when the store is too large, the listing when it is due.

**A new build** goes first. The housekeeping ends the path that it is at, stops, and closes its connection. After the build a new round does the rest. It does not wait with the connection open: the database would stay awake, no other machine could collect, and a claim would look like one of a dead machine. So nothing that a build does waits for it.

**The notes** are in memory. The machine takes a temporary root for the outputs and the inputs before the build gives up its own. A note that fails, or takes 10 s, is left out, and fails no build. A build that failed or was cancelled leaves no note. An upload that fails loses its note and its root. When pynixd stops, it ends the
housekeeping before it closes the database.

**The controller** has to know that the machine still works. Each machine sends it a sample of its health every 2 s (`PynixdHostHealthStream`), which already says `leaving`. It has a field `housekeeping`: absent, working or done, and one line about what was done, for the
log of the controller, as the machine's own log ends with it. The machine says "working" before it answers a build that left a note. The field is set when the sample is sent.

**The rule is one condition more:** *a machine that works is not at its end.* It counts for each reason to end a machine without a build: idle, used (`single_use`), and one that lacks what the builds need. Such a machine still counts for `max_instances`.

- `idle_seconds` stays, and counts from the last build, beside the housekeeping. So the time is not added. The large pools get 10 s, today 30. It covers the gap between two builds of one command.
- The machine ends when that time is over and it said done at least 1 s after its last build. The samples and the answers share one connection, so such a word is newer than the note. The end of the build is the end of its worker (`Scheduler.pool_build`), as a step of the provisioner can start before it, or miss a short build. The provisioner wakes at the change, and does not wait for its next round.
- After `housekeeping_seconds` (600) without a build it ends in any case. This is a time of its own, as a guest of another pool does not renew the idle time.
- Without samples the last known state counts, up to the same limit. A machine that says at its registration that it does this work counts as one that works until its first sample.
- A pool claims no build for a place that a working machine holds and that takes no more builds.
- `min_instances` and machines that are paid for stay, as today.

**Old and new together.** The controller allows the late uploads when the machine joins (`Lease`). An older controller does not, and the machine then uploads before its answer, as today. The same field gives the guard on the machine its longer limit.
An older machine has no field, and ends as today.

**What is at risk**, as an upload is no longer done before the answer:

- a machine that AWS takes back, or whose connection to the controller is lost, takes its notes with it. So does a stop of the controller, which ends its machines. The client has its result, and the next machine builds what is missing;
- a build of several steps on one machine runs longer without a copy, as nothing goes up before the last one ends;
- a second machine that asks for a result in that time does not find it, and builds it again. A pool with one machine does not meet this.

The code: `pynixd/housekeeping.py` on the machine, `Held.works_until` in the provisioner. `housekeeping_seconds = 0` turns it off for a pool: a build uploads before its answer again.

### The writer on the machine

`PoolStoreWriter` (`pynixd/pool_store_writer.py`) does the work of `LargeResults` when the bucket has a `catalog`. `Housekeeping` keeps the notes, their roots, the start and the word for the controller.

**One round for all notes.** `LargeResults` works off one note after the other. Here one round (`PoolKeeper.round`) takes all notes that wait, so the machine connects once. The results of all notes go before the inputs of any.

**A round stops**, it is not cancelled: it ends the paths that it is at, and cleans up the ones that wait. A claim that is cut off keeps its path from all machines for 15 minutes. It stops

- when a build starts. Its notes stay for the next round, also when that build has ended before the round looks: a stop holds until the round has ended;
- a minute before the controller ends the machine, `housekeeping_seconds` after the last build. The machine has the number from its lease, or takes 600 s. Its notes are gone then. A cancel two minutes later is the reserve;
- on a machine that AWS takes back, when a new result waits. There a round takes results alone, and an input that is on its way ends at its next read. Builds no longer stop it.

**What goes in.** Each of these is a *root*, and the store gets its whole closure. The record has the time of each root.

| Root | When |
| --- | --- |
| each output of a build | the build passed, and one output has at least `publish_from` bytes |
| an input, or what an input refers to, of at least `inputs_from` bytes | no public cache has it |
| a path that a build used or answered with, of the same size | the store has it, and no public cache |

The last row is for the last use. A build that failed or that may not publish used its inputs too, and one that found its result on the machine used that. Without `inputs_from` the inputs are in this row alone, and the size is `publish_from`.
A path that a public cache has is no root: the next machine gets it there. It can be in the closure of one, and then it goes in.
When a public cache does not answer, the inputs that only it could have are left out of that round.

**What must not go in.** The other machines take each path without a signature. So each path of the closure of a root has to be one of these, or the root is left out, and the machine says why:

- built on this machine, and not by a plugin of a rule without a signature (`UnvouchedPaths`);
- signed, or named by its content. The machine sees that a signature is there, and does not check it, as for `inputs_from`;
- the same as in the store, by the hash of its NAR. `results/` does not count, as it takes unsigned inputs.

`results/` takes a result with an unsigned input in its closure. This store does not: such a path comes from a client, and with whole closures it can have the name of one that a public cache has.
For the same reason `store/` comes after the public caches (`priority` 50): a machine takes glibc with its signature, and only what no other cache has from here.

**Outputs of one derivation** go together, as a machine that lacks one of them builds all. A touch of a path is one of the valid paths with the same deriver too.

**No build waits, also without a controller that allows it.** An older controller cannot send the option `catalog`. pynixd refuses a pool that has it with `housekeeping_seconds = 0`. On a machine that no pool started, the rounds run in the background.

**A failure.** An add that failed, a bucket or a catalog that is gone, or a NAR that gives no byte for 60 s: no round begins for 10 minutes. The notes of that time are dropped, and the machine says so. A step after the add that fails is only said, as the uploads are done. A bucket that did not open costs its notes, without the pause.
At most 100 notes wait, as each holds a temporary root.

**Reads.** `store/` is a second `PoolResultsStore` beside `results/`, with the same 10 s and the same pause after a failure. Each question for a path asks both at once.

**The login** (`pynixd/store/catalog_login.py`) signs the token with the credentials that the requests to S3 have, for the region of the bucket. A host of AWS in another region, or an end point that only reads, is refused at the start of pynixd. AWS signs the certificates of its databases itself, and no system trusts them.
So pynixd brings AWS's list (`rds-global-bundle.pem`, 114 roots, the first ends in 2061), and checks the name of the host too (`verify-full`).

exists: `PathSource`, `PoolKeeper`, `PoolResultsStore`, `S3Bucket`, the stall watch of `LargeResults`; botocore's `generate_db_auth_token` needs a client of RDS, which loads the model of that whole service. A test compares its token with ours. None found for a list of roots: rds, sslrootcert, in nixpkgs and the dependencies.

### The record of the runs

Aurora costs money from the first connection until 5 minutes after the last one. Most edits write nothing, so most runs would wake it to touch the same few paths again. So the object `housekeeping.json` below `store/` records the last runs:

- the id of the store, as the bucket and the catalog have it;
- when a collection last left the store too large because all that is left was used in the last `keep_days`. One that ended for another reason, as a failed delete, is not recorded;
- when each closure was touched last, by the hash of its large path, for the last day only.

Each time is one of the database's clock. Before it connects, a machine can compare it with its own clock only. So a time up to 5 minutes in the future counts as now: a machine whose clock is a second behind would else connect after each build. A time further in the future counts as none, as a wrong one would stop the touches of all machines.

The machine reads it first. It connects to the database only when at least one of these is true:

| Due | When |
| --- | --- |
| an upload | a large path of the build is not in the bucket |
| a touch | a closure that the build used has no touch in the last 24 hours. So `keep_days` protects a path for at least one day less than its number, and must be at least 2. The option says so |
| the listing | the time in the object `last-listing` is older than 7 days |

A collection is no reason to connect: the store grows by uploads only, and a run that uploads is connected. It asks for the size each time, with one query. A collection that freed too little is tried again after 6 hours, not at each upload.

A run that connects also does the sweep, so what a dead machine left does not wait for a full store. A step that fails does not keep the next ones from their work.

A large path that the catalog has and the bucket has no narinfo for makes the listing due at once, as no add would write it, and each build would wake the database for it.

**One add does both, the upload and the touch**, as an add touches the whole closure and then writes what the catalog lacks. So a path that looks complete from the bucket, and is not valid, is written again: a machine that died between the narinfo and the registration leaves one.

**Only what is certain goes into the record.** A closure is recorded when its add ended and none of its paths failed, with a time from before the add. An add whose touch has no answer records nothing.

After its add, and after a collection that found nothing old, it writes the record again, on the condition that it is the version that it read (`If-Match`). When another machine was faster, it reads that one, adds its own times, and tries again, three times at most.

The record only saves work. Without it, with a damaged one or with one of another id, all is due. A record that lost a run makes the next machine do that work once more. A touch that is skipped makes the time in the database older, by a day at most. After a restore of the database from an older copy, the administrator deletes the record: it can name touches that the copy lacks. The guide says so.

exists: `last-listing`, the same idea for the listing alone. A table in the catalog would need the connection that this saves.

### An add

The writer is new and small: `SharedPoolStore`, with the catalog and the bucket and no store directory. Each upload gets a name that no other upload has:
`nar/<start>-<random>-<NAR hash>.nar.zst`, with the start by the clock of the database. Two paths never share an object here.

1. Touch the path's closure, so that no collection takes it now.
2. **Insert** the row with that name. There is a row already:
   - its path is valid: done;
   - it is younger than 15 minutes: another machine uploads the path. Leave it out for now;
   - else: do the delete below on that row, and insert again.
3. Upload the object.
4. PUT the narinfo, on the condition that none is there (`If-None-Match: *`). One is there: **first read it, then ask whether the row still has our name, then** delete the version that was read (`If-Match`), and try
   again. When it is our own, go on.
5. In one transaction: write the file hash into the row **where it has our name**, and register the path. The foreign key refuses it when a reference is gone. A path may refer to itself.

What a failure does:

- *A certain one*, at any step (a damaged source, S3 refuses, no row has our name, a reference is gone, the database refuses): the clean-up below, with our name.
- *No answer*: the path may be valid. Do nothing. The sweep looks later.
- *Another path of the add fails, or the add is cancelled*: it does the delete of the sweep for each claim that it has. So a claim stays only when the machine dies.

At the end, the machine asks again for the paths that it left out. What refers to them is uploaded in the meantime, and gets its narinfo and its registration when they are valid. The limit is the one of the housekeeping.

Up to 4 uploads run at once. Steps 4 and 5 go in the order of the references.

The machine's own store gives the NAR and what the registration needs (`PathSource`). So a `.drv` goes in as any path does: its checks read the derivations that it names, and the
shared store has no files to read them from.

A refusal by the bucket, or a catalog that is gone, ends the whole add. A damaged source, a lost row or a missing reference ends only that path and what refers to it.

### A delete, and the clean-up

A delete is one transaction and then the clean-up. The transaction locks the row, then the path in `ValidPaths`, then its time of last use, in this order. No row: stop. Then, in statements of their own, it looks again: is the path valid, when
was it used, does *another* path refer to it? If it may go, it removes the path from `ValidPaths` and **marks** the row: its name gets the prefix `deleting:`, which no step of an add matches.

**The clean-up of a name** serves the delete, the sweep and a failed add:

1. Read the narinfo. If it names this object, delete the version that was read (`If-Match`). S3 answers 412 when it is another version by now, and that is no error.
2. Delete the object.
3. Delete the row that has this name, marked or not.

Each step can be done again, by any machine.

### Who cleans up what

- **The sweep** takes each row whose path is not valid and that is marked or older than 15 minutes. It runs before a collection and at step 2 of an add. It waits for no upload.
- **The listing** compares the bucket with the catalog. It reads the names in S3 first and the rows after: a name whose row is gone never comes back. It looks only at `nar/` and `*.narinfo`, and runs when the object `last-listing` is older than
  7 days, whether the store is full or not.
  - An object that no row names goes. So does a narinfo whose path has no row.
  - A valid path, older than the listing, whose object or narinfo is not there: it goes, after all that refers to it. A rule of the bucket, a delete by hand or an old copy of the database can cause that. Otherwise the path would stay broken for
    ever, as each add takes it for done.

### Why no lock is needed

A lock belongs to a session, and a session can break while a request of it is still under way. The database cannot call such a request back. So nothing here depends on a lock between machines:

- a late **delete** names an object, or a version of a narinfo, that no later add uses;
- a late **narinfo** meets another one and is refused, or stands alone until the next add or the listing removes it;
- a late **COMMIT** holds the row, so a delete waits for it and then sees a valid path. When the delete was first, step 5 finds no row of its name.

A model tried each order of up to three adds and two collections of a path and its reference, with requests that arrive late or twice and up to two machines that die: 1.9 million states in the largest run, no fault. Without any one of the rules
(insert only, the mark, the condition of the PUT, the listing, the foreign key of `Refs`, the look at the referrers, the order of step 4) it finds one.

### The right bucket

The catalog and the bucket have the same id, as a central store has it (`BucketContent.claim`). It reads the bucket first and the catalog after, as another machine may write both at that moment. Here the rule is stricter: a bucket with an id and a catalog without one do not belong together. Otherwise a new, empty
database would let the listing delete the whole store.

Before the first machine writes the id, it tries the conditions on an object of its own: a PUT where an object is, and a PUT and a DELETE that name an older version. Each must leave the object, and the ones that name the version of now must work.
A bucket that ignores one answers with success and deletes, and nothing would show it. So the store refuses that bucket before a path is in it. It costs about 12 small requests, once for each store.

### Last use

In the housekeeping after a build, and after a result that came from this store, the machine adds the closure of the paths, which touches all of it in one statement, when the last touch in [the record](#the-record-of-the-runs) is a day old. Paths that the catalog lacks are left out. The statement locks the paths first, so it waits
for a delete on its way and leaves that path out. Without the lock the foreign key refuses the whole statement, and with a collection of many paths each further try can meet the next one.

A new path starts with the time of its add by the clock of the database, not with the age that it had on the machine. An add that wrote something touches the closure once more at its end. By the times of the registrations each reference would look older than what refers to it, and a collection would need a round for each layer.

### A collection

**When.** In the housekeeping, when [the record](#the-record-of-the-runs) says that it can be due. One query then says whether it is: the store is larger than `capacity`. `keep_days` protects what was used
lately, also when the store is too large; the log then says so. The sum costs one query, so no size is recorded after each build.

**Who.** One machine at a time, by an advisory lock of the session that nobody waits for. It only saves work: two at once leave a consistent store.

**What.** The least lately used paths, until the store is 10 % below `capacity`; among equal times the newest row first (`id DESC`), as a reference has the smaller id. A path is refused while another refers to it, and can be
older than that one when its closure was added and never touched after. So when a round has ended, the query runs again, until the store is small enough or a round frees nothing. The size comes from the table each time. It is the size of the objects in the bucket, not of the NARs. It deletes one path at a time, as nobody waits for it.

A machine of a `single_use` pool does its housekeeping too, and ends after it.

**A reader** can lose a path during its download, when nobody used that path for `keep_days` and the store is full. So no roots are in the database.

### The database

| | Aurora Serverless v2, 0 to 1 units | RDS `db.t4g.micro` | RDS `db.t4g.small` |
| --- | --- | --- | --- |
| while machines run | $0.07 an hour at half a unit | $0.016 | $0.033 |
| while none runs | nothing | $0.016 | $0.033 |
| a month, with 35 hours in use (a guess) | **about $2.50** | about $14 | about $26 |
| after a pause | about 15 s until it answers, 30 s or more after a day | none | none |

Prices for Stockholm from the price list of AWS, 2026-12-31. Aurora adds $0.11 for each GB in a month, RDS $0.12 for at least 20 GB.
[Aurora pauses](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-serverless-v2-auto-pause.html) 5 minutes after the last connection closes.

**Decided: Aurora.** The pause costs no build any time: the machine connects after its answer. No other program holds a connection, so the controller has none.

**The login** is the role of the machine ([IAM authentication](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/UsingWithRDS.IAMDBAuth.html)): a token for each new connection, signed as a request to S3 is.
A token lasts 15 minutes, so each connection asks for its own. No password is on the machine or in its user data. The role gets one right more, `rds-db:connect` for this one user. Builds cannot get the role: the address that gives it is closed for them.
TLS is always on, with AWS's root certificate.

**The tables** are those of a store on PostgreSQL. No new table, no new column. The first machine makes them, and a second one waits for it. A machine whose pynixd is older than the tables does not use the store, and builds go on.

**The set-up** is done once by the administrator of the database: the user, its right to log in by a role (`rds_iam`), and a database that it owns. The guide has the statements.

## Waits

Each connection has 60 s to open, as the database may have to wake. It sets `statement_timeout` 10 s, `lock_timeout` 5 s, `idle_in_transaction_session_timeout` 15 s, keepalives, and
`tcp_user_timeout` 25 s, as keepalives stop while an answer is not confirmed.
The client has a limit of its own: 15 s for a statement, a COMMIT and a ROLLBACK. Then it closes the connection, and the result counts as unknown. This is for these connections only; the general question stays nixidae/nixidae#2400.

| Who waits, for what | What ends it | It never answers | The one who waits is cancelled |
| --- | --- | --- | --- |
| A build | for nothing here | – | – |
| The housekeeping, for the catalog | connected: 15 s, or 30 s and more, after a pause | 60 s. Then nothing is written | the paths stay on the machine |
| The housekeeping, for its uploads, and for paths of another machine | they end | 60 s without a byte, and 600 s in all | the row stays for the sweep |
| The housekeeping, for its last use | one statement | 15 s, then it is left out | – |
| The controller, for the housekeeping | a sample that says done, after the idle time | 600 s after the last build | the machine ends as today |
| A delete, for a row that a registration holds | the COMMIT | 5 s, then the next sweep | the transaction ends |
| A collection or a listing, for S3 | the answer | 10 s for a request. After 3 failures it ends | the next one goes on |

After a failure of the catalog, the housekeeping says done, and the controller logs why. Reads go on: they ask S3 only.

**The worst case:** a build waits for none of it; today it can wait 390 s. The machine can live 10 minutes longer, about $0.20.

## Harm to others

- **A build** gets less of the network and the processor when it starts while the housekeeping ends a path. An upload has the weight of a build, as the save of a tree has.
- **The transfer to the client** shares the network of the machine with the uploads. A large machine has far more than the line to the controller takes. Step 3 measures it.
- **The first builds after the switch** write whole closures. Step 3 measures it with a real closure.
- **Trust.** A machine that was taken over can write any path and any row, for each pool that uses the store. It can also drop the tables. Today it can write any path of the bucket. [Trust](../trust.md) says so in the same commit.
- **Other stores.** Nothing changes in `BucketContent`. A central store in a bucket keeps its lease and its shared objects.

## Seen from outside

| What | What says it |
| --- | --- |
| written, or not, and why | `provisioning_housekeeping` in the log of the controller, with the line of the machine. The log of the build has ended by then |
| a collection | `pool_store_collected`: paths, bytes, seconds, size before and after |
| the catalog is out of reach | `pool_store_closed`, with the reason and the next try |
| an add that lost its row, or whose result is unknown | `pool_store_add_lost` |
| the listing found something | `pool_store_strays`: objects, narinfos, bytes. More than a few point to a fault |

## Upgrade and the way back

- An installer from before this refuses the option `catalog` and does not start. So the installer goes first, as for `bucket`.
- The machines go on reading `results/` until its rule has emptied it. A result that has no signature goes into `store/` when it is built again after that, once.
- The bucket keeps its rule that ends incomplete uploads. Only a rule that deletes objects must not reach `store/`.
- Back: remove `catalog` first, as an older pynixd or installer refuses the option. The machines write below `results/` again. No machine reads `store/` then, so each large result that is not in `results/` is built once more.
  Then delete `store/` and the database, both of them: one without the other is refused for good.
- Pools that share the store get their installers together. When a new pynixd changes the tables, an older one does not use the store, so it touches nothing, and the others collect what it needs.

## Tests

All with a real PostgreSQL. Each one ends with the checker.

| What | Without the change |
| --- | --- |
| the model of the interleavings, as a test | – |
| a build answers while S3 and the database are out of reach | it waits |
| a build that starts during the housekeeping; one that is on its way when the machine says done | the machine ends with a build on it |
| a sample that is older than the answer; samples that stop; a machine that always says working; a `single_use` machine | ended too early, or never |
| an older controller with a new machine, and the reverse | the uploads are lost |
| a failed upload in a pool with `min_instances`; a stop of pynixd in the middle | roots that stay for ever; a write to a closed database |
| a path that names itself; a damaged source; a refused transaction | uploaded for ever, or blocked for 15 minutes each time |
| an object that is deleted by hand, then a listing | the path is broken for ever |
| two machines that write two results with one common reference | one result is never written |
| a delete, a narinfo and a COMMIT that arrive late, each before and after the other machine's step | valid with no object; valid with no row (both seen) |
| a start and a collection during an upload | they wait (seen) |
| a collection of a path that an add refers to, at each step of the add | a narinfo that points to nothing |
| a machine is killed at each step of an add and a delete, then another one sweeps and lists | an object, a narinfo or a row that stays |
| an answer that is lost after the COMMIT | the object of a valid path is deleted |
| a path is used between plan and delete | deleted although used |
| ten builds in a row that write nothing; a record that is missing, damaged, of another store, from the future, or written by two machines at once | the database wakes for each build; work that is never done again |
| a touch whose answer is lost; one of a path that has a narinfo and no valid row | recorded as done, and the path goes while it is in use |
| three machines that write 40 GB each into a store that lacks 50 GB to its `capacity` | nobody collects |
| an empty database beside a full bucket | all is deleted |
| the server stops (`SIGSTOP`), refuses, or ends the sessions, at each step | the build waits past its limit, or fails |
| a connection that opens after 15 minutes | the login fails |
| a PUT that is sent twice, and S3 answers 412, 409 and 404. moto checks the conditions too, as it has its own reading of S3 | the add fails, or goes round |
| `nix copy --from` of a whole closure, with stock Nix, no other cache and `--no-check-sigs` | – |

As today, what the machines write has no signature, so stock Nix needs `--no-check-sigs` or `trusted=1`.

## Steps

1. **Built.** Conditions on requests to S3. Then `SharedPoolStore`: the add, the delete, the sweep and the listing, with the model as a test.
2. **Built.** Last use, the collection, and the record of the runs (`PoolKeeper`).
3. **Built.** The housekeeping: after the answer, the field in the sample, the end of the machine. It serves today's `results/` too, so it goes live before the database. nixidae/nixidae#2461.
4. **Built.** The option `catalog`, the login, and the writer. Guides, trust, permissions.
5. AWS, with the maintainer's word: the cluster, its network rule, and the right for the role.
6. Live: the first machine shows that the real S3 keeps the conditions, or it refuses the bucket. Then an edit must cost no more than today (115 to 124 s). Kill a machine during an upload and during a collection. Then both pools use it.
7. Later: the save of the tree goes into the housekeeping too. It took 6 s of an edit. A next build with the same tree then has to wait for it.

## Findings

The first review, 2026-12-31. It wrote the model.

| Finding | Answer | Reason |
| --- | --- | --- |
| A narinfo that arrives late stays for ever, or replaces the right one | accepted | true. The condition of the PUT, and the listing of narinfos |
| "No file hash" means both "uploading" and "being deleted" | accepted | the mark |
| The upsert of the row can overwrite the row of a valid path | accepted | insert only |
| The shared locks can go | accepted | the model needs none. With them go two connections, a listener and three waits |
| The hash belongs into the registration | accepted | one state less. The model was run again for it |
| A lost answer is not "no row" | accepted | an unknown result leaves all to the sweep |
| An empty database lets the listing delete the store | accepted | the id, with a stricter rule |
| A touch does not stop a delete that has started | accepted | the order of locks in the delete, and `FOR KEY SHARE` |
| The limits of the server do not bound the client; keepalives do not find each dead machine | accepted | both limits are listed |
| Oldest first is not referrers first at equal times | accepted | `id DESC` |
| Results that are only downloaded are never touched | accepted | they are |
| The parts named "as it is" need code | accepted | the table says which. A writer of its own is smaller than a second mode of `BucketContent` |
| The switch stops reading `results/` | accepted | both are read until it is empty |

The second review, on the same day. It put a path and its reference into the model, and ran the statements on PostgreSQL 18.

| Finding | Answer | Reason |
| --- | --- | --- |
| Step 4 must read the narinfo before it asks for the row; the clean-up needs a condition | accepted | the order and one clean-up for all are written down |
| A path that names itself can never be registered | accepted | "another", and the foreign key in place of a lock of our own |
| A valid path that lost its object stays broken | accepted | the listing takes it |
| What refers to another machine's upload is lost, and glibc is in each closure | accepted | asked again at the end. The housekeeping has the time, as no build waits |
| A certain failure had no rule | accepted | it cleans up |
| An old closure that was never touched makes a round delete the wrong paths | accepted in part | the rounds. The first round can still take a younger path before an older one that something refers to |
| A lock of a transaction ends after 15 s without a statement | accepted | a lock of the session |
| Locks in the wrong order gave deadlocks | accepted | the row first |
| The listing would delete the id of the bucket | accepted | only two kinds of names |
| Two machines at the first start can refuse a good bucket | accepted | the bucket first, then the catalog |
| The bound of the size is soft | accepted | the table says so |
| No age is needed in the listing | accepted | S3 first, the rows after |

The third review, on the same day, of the housekeeping:

| Finding | Answer | Reason |
| --- | --- | --- |
| Two more reasons end a machine, and it stops to count for `max_instances` | accepted | one condition for all |
| A gap in the samples ends a machine that works | accepted | the last known state counts |
| A new machine under an older controller loses its uploads | accepted | the controller allows them |
| A machine that ends at once can miss the next build of one command | accepted | `idle_seconds` stays as the least time. With it goes the rule of two samples |
| The start needs no "has begun to read" | accepted | 5 s after the answer |
| The warning of AWS does not reach the machine | accepted | the promise is gone. The controller alone sees it on these pools |
| A stop of the controller or a lost connection loses uploads | accepted | listed as a risk. The client has its result |
| When the roots are taken, and what ends them | accepted | "The notes" |
| A hand-over is refused while a machine lives, now up to 10 minutes longer | accepted | as with each build today; the restart then takes the machine down |

The fourth review, on the same day, of the code of step 3 and of the record:

| Finding | Answer | Reason |
| --- | --- | --- |
| A word from before the note counts, as the end of a build was the time of a step | accepted | the end of the worker sets it |
| A note that fails fails the build, and can wait without a limit | accepted | caught, and 10 s |
| `min_instances` starts a machine above `max_instances`, and a pool claims builds for a place that it does not have | accepted | both count the machines that work |
| A machine that has not spoken yet ends with its note | accepted | the registration says that it does such work |
| A read that outlives its limit counts as an upload | accepted | the step fails |
| The record cannot know what others wrote since | accepted | no size in the record. Each run that uploads asks |
| A touch that is recorded and did not happen loses a path in use | accepted | only confirmed ones, by the clock of the database |
| A path with a narinfo and no valid row looks complete | accepted | the touch returns it as missing |

The maintainer, on the same day:

| Finding | Answer | Reason |
| --- | --- | --- |
| Record the runs, so that they are not too many | accepted | the record in the bucket. It also lets the database sleep |

Found while step 2 was built:

| Finding | Answer | Reason |
| --- | --- | --- |
| The question whether the listing is due connected to the database | changed | the time is in the object |
| "A time in the future counts as none" wakes the database after each build of a machine whose clock is a little behind | changed | 5 minutes are allowed |
| The touch does not have to return the paths that are missing | simpler | a touch that is due is an add |
| A closure that is never used again needs a round for each layer | changed | one touch at the end of the add |

The review of the code of step 2, on the same day. It found no way to lose a path in use:

| Finding | Answer | Reason |
| --- | --- | --- |
| A round that waits for a build holds the connection, the lock of the collection and its claims | accepted | it stops, and a new round goes on |
| A valid path whose narinfo is gone wakes the database after each build, until the listing is a week old | accepted | the listing runs at once |
| One step that fails skips the next ones, and the same leftovers can end each sweep | accepted | each step has its turn, and the sweep takes them in no order |
| The paths of one touch can have two times | accepted | the time of the statement |
| A collection that is cut off leaves no line in the log | accepted | it always writes one |
| A damaged object with a very large number stops each round | accepted | it counts as no time |
| An add that waits for a dead machine's claim can use up the time of the round | left | it ends when the claim is 15 minutes old |

Found while step 4 was built:

| Finding | Answer | Reason |
| --- | --- | --- |
| One failed upload left the claims of the uploads beside it, and the next add waited 15 minutes for them | changed | an add that ends early gives them back |

The review of the code of step 4, on the same day. It found no way to delete the object of a valid path:

| Finding | Answer | Reason |
| --- | --- | --- |
| A path that came as a delta counts as built on the machine | accepted | the receiver of a delta clears the mark, as for each other copy |
| `results/` vouches for an unsigned input | accepted | only the store does |
| A build that begins just before the limit loses the notes | accepted | the limit then counts from the end of that build |
| The closure of each root is quadratic, on the event loop | accepted | 0.34 s for each root with 6,000 paths before |
| The listing does not stop for a build, and a cut-off one pauses the uploads | accepted | it stops, and stays due |
| A collection that a build stopped does not go on | accepted | the next round connects for it |
| A machine that ends still uploads what was used | accepted | results alone |
| Nobody checks a signature | left | as today, and [Trust](../trust.md) says so. The key of the controller is not on the machine |

Two reviews of "The writer on the machine", 2026-12-31, before its code:

| Finding | Answer | Reason |
| --- | --- | --- |
| A machine's own copy of a public path goes in with the closure of a result, and is taken before the signed one | accepted | one rule for each path of each closure, and the priority |
| That the bucket has a path does not say that the copy here came from there | accepted | the hash of the NAR decides |
| A short build between two looks makes a stopped round look complete, and its notes go | accepted | a stop holds until the round has ended |
| A result that is on the machine already is never touched, nor are the inputs of a build that failed | accepted | the third row. The machine gets the request in each case |
| Whether a path came from the bucket cannot be seen in the question of the controller | accepted | the row needs neither the question nor the origin |
| A small output is collected while the large one of the same build is in use | accepted | the touch takes the same deriver |
| A failure of the sweep, or a silent public cache, costs the results of 10 minutes | accepted | only a failed add pauses |
| 600 s do not fit the limit of the controller | accepted | the number of the lease |
| On a machine that ends, a result waits for inputs that are on their way | accepted | no inputs there |
| Notes grow without a bound on a machine that always builds | accepted in part | a bound. Work beside the builds is not wanted |
| A path that takes longer than the limit is uploaded again after each build | left | at the measured speed it would have more than 100 GB |
| `ca_file` names a file that nothing puts on a machine | accepted | the option is gone |
| The way back, and pools with two versions of pynixd | accepted | "Upgrade and the way back" |
