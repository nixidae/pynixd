# The binary cache, compressed

Status (2027-01-02): built. The design was reviewed twice. nixidae/nixidae#2520.

pynixd's [binary cache](../guides/binary-cache.md) sends each NAR as it is. On a slow link that is two to three times the bytes that it must send. This page adds a second
address to the same cache, `/zstd`, where each path is compressed while it is sent.

## Measured

2027-01-02, from dynhetz to a phone over WireGuard. The link gives 1.7 MB/s, and four connections at once give the same in all.

| 60 MB of Chromium's main program | On the link | Time |
| --- | --- | --- |
| ssh | 60 MB | 33 and 37 s |
| ssh with `-C`, which is Nix's `compress=true` | 52 MB | 30 to 33 s |
| `gzip -1`, then ssh | 31 MB | 19 s |

ssh's own compression hardly helps, and Nix has no other for `ssh-ng`. A copy of 1,322 MB with `compress=true` took 619 s. zstd at level 3 makes the largest of its paths 294 MB of 991 MB.

## What exists

| Part | Where | Use here |
| --- | --- | --- |
| The cache: narinfo, NAR, upstream NAR | `http_server.py` | the same handlers, with an encoding |
| A streaming compressor, level 3 | `compressor` in `store/s3_upload.py` | as it is |
| The narinfo of a raw NAR | `to_narinfo`, `_uncompressed_narinfo` | two of its lines change |
| zstd between two pynixds | [delta transfer](delta-transfer.md) | no use: a stock Nix reads here |

## Design

```console
$ nix copy --from http://127.0.0.1:8080/zstd /nix/store/…-nixos-system
```

- **`/zstd/nix-cache-info`** is the same answer as `/nix-cache-info`.
- **`/zstd/<hash>.narinfo`** says `URL: nar/<hash>.nar.zst` and `Compression: zstd`. All else is the same. The signatures too: they cover the path, the NAR's hash and size, and the references, and never the
  file. There is no `FileHash` and no `FileSize`, as nobody knows them before the NAR is sent. Nix needs neither: it checks the NAR's own hash.
- **`/zstd/nar/<hash>.nar.zst`** is one zstd frame, made as the NAR is read, with no `Content-Length`.
- A path that the store lacks and an upstream cache has works in the same way. The NAR is unpacked from the upstream's file, and packed again.
- `/zstd/nar/<hash>.nar` and `/nar/<hash>.nar.zst` are not there: 404. One URL gives one kind of bytes.
- There is no setting. The client chooses by its URL. A client on the same host or on a fast network uses the plain address and pays nothing.
- No uploads under `/zstd`. The password counts there as it does for the plain address.

### The work

- The compressor runs on a worker thread, in pieces of at least 1 MiB. One piece takes about 3 ms, so the event loop waits for none.
- **Half of the cores, at least 1 and at most 4,** for all downloads together: a `CapacityLimiter` of the server's own. Four give about 1.2 GiB/s of raw NAR. A download holds a place for one piece, and never while it waits for the
  client or for an upstream. The sampler of the worker threads reports the limiter under the name `nar`.
- **The compressor is dropped, and never closed.** After an error or a cancel nothing calls it again. aiohttp cancels a handler with a plain `Task.cancel()` as it stops, which does not wait for the thread, and a second call beside
  a running one ends the whole process (SIGSEGV in 3 of 3 tries). `flush` comes only after the last whole piece. Each download has a compressor of its own.
- Memory for each download: a piece, its output and the compressor's window, about 4 MiB. What an upstream reads ahead comes on top, as it does for the plain address.
- `pynixd_http_nar_bytes_sent_total` counts the bytes that go to the client.

### For both addresses

One function sends a NAR, packed or not. So these two hold for the plain address too:

- It counts the raw bytes, and a NAR of another size than the narinfo's is an error. The `Content-Length` finds that today, and a packed NAR has none.
- `HEAD` gets the headers and no NAR. Today pynixd sends the body too, which breaks the connection.

### When something fails

| Fault | What happens |
| --- | --- |
| The NAR cannot be read to its end, or has another size | pynixd logs it and closes the connection. The chunked body has no end, so Nix sees a broken download. An HTTP/1.0 client, such as an old nginx with its defaults, cannot see that; there the unfinished zstd frame and the NAR's hash refuse the path |
| The client goes away | the next write fails. The reader is closed, the compressor is dropped, and the hold on the path ends |
| The client is silent | nothing ends the download, as today and as [waits](waits.md) says: a healthy Nix stops reading while it waits for a lock. It keeps its memory, the hold on the path, and a connection to the store or the upstream |
| Many clients download at once | no limit, as today. Each download under `/zstd` costs about 4 MiB. A cache that strangers reach belongs behind a proxy with a limit |
| A download breaks off, or pynixd stops | **the copy fails.** Nix tries again only when nothing has arrived yet, as neither address offers ranges (`filetransfer.cc`). The paths that are complete stay, and the same command goes on with the rest. As a substituter, the cache counts as down for 60 s |
| An old Nix without zstd | it refuses the narinfo's `Compression`. Nix reads zstd since 2.4, and the client chose the address |

## Alternatives

| Idea | Verdict |
| --- | --- |
| `Content-Encoding: zstd` when the client's `Accept-Encoding` allows it | refused. Every Nix asks for it, also one on the same host, so it needs a setting. An address cannot decide either: a phone behind `ssh -R` comes from 127.0.0.1 |
| `/zstd` with `Content-Encoding: zstd` and the plain narinfo | refused. It saves the change of two lines, and needs a client whose curl knows zstd. curl then unpacks on the one thread that Nix has for all its downloads |
| A limit for a silent client, or a lowest speed | refused. The rule in [waits](waits.md): a stalled copy is cut only when somebody waits for what it holds |
| Each narinfo says zstd, on the one address | refused. It costs each local client the work twice |
| Keep the compressed file | refused for now. The disk of dynhetz is nearly full, and a path goes to one phone once |
| A wrapper that packs the `ssh-ng` stream on both sides | refused. It needs a program on the receiver |
| A higher level | level 3 first. To be measured on the real copy |

## Tests

1. A stock Nix copies a path from `/zstd`, and its NAR hash is right. The same path from the plain address is raw, as before.
2. The narinfo differs from the plain one in `URL` and `Compression` alone, for a path of the store and for one of an upstream.
3. The crossed kinds of names give 404: `.nar` under `/zstd`, and `.nar.zst` on the plain address.
4. An upstream's path, which the store lacks, comes compressed.
5. A store that fails after two pieces of data that does not compress: the raw socket got bytes, and no end of the body. An upstream's NAR of the wrong size: the same.
6. `compress` and `flush` run on worker threads. With a compressor that blocks, one download more than the limit waits. The limit is 1 on one core.
7. The server stops while a compressor call runs: nothing calls the object again, and the hold ends.
8. A client that stops reading holds no place, and gets the rest when it goes on.
9. `HEAD` on a NAR, on both addresses: headers, no body, and the connection serves the next request.
10. A cache with a password refuses `/zstd` without one.
11. An empty file and a NAR below 1 MiB come whole.
