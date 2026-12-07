# Cooperative checkpoint and slot handoff

`Slot` starts one subprocess at a time. Each `step()` hashes the next 4 KiB input chunk into a rolling SHA-256 chain. `checkpoint_and_release()` asks the child to file-sync and replace its progress record, then waits for the process to exit before yielding the slot. The same label resumes from that record when the bytes match the stored source identity. The caller chooses which job starts next. Use one slot controller per working directory, stable input, and labels unique to jobs. The worker reads the input into memory. The checkpoint covers cooperating process exits, without a parent-directory sync or durable job queue. `demo.py` uses POSIX pipes.

## Restartable job queue

`JobQueue(root)` (in `slot.py`, with `QueueBusy`) turns the same worker into a durable, multi-controller queue inside one dedicated local directory:

- `submit(label, source, after=None)` persists the job and the SHA-256 of its input at registration time. Labels are 1..64 ASCII alphanumeric characters and unique for the directory's lifetime; inputs are regular files up to 64 MiB; at most 64 jobs and 8 dependencies per job. Rejected registrations raise `ValueError` and never enter the order.
- `status(label)` returns `(state, position, chain)`. Only `done` carries a length and chain; `pending`, `blocked` and `input_changed` return `None` for both.
- `run_one(observe=None)` first confirms an already delivered result (emitting one `ready` with `pid=None`), then resumes the earliest interrupted job, then runs the earliest pending job whose dependencies all succeeded with the exact registered chains. It returns the handled label, or `None`.
- A non-blocking `flock` on `slot.lock` guarantees one digest subprocess per directory; another live controller gets `QueueBusy`, and a SIGKILLed controller releases the lock through the kernel.
- Each reported chunk is fsynced to the job's checkpoint before the `progress` callback, so a controller killed in a callback is replaced without recomputing reported chunks. A checkpoint marked complete wins over any later change to the original file.
- Dependency mismatch, an upstream `blocked`/`input_changed`, or a changed input mark the job terminal (`blocked` or `input_changed`), propagate to downstream jobs, and never spawn a worker; independent jobs still run.

The worker gained a `C` command (durable checkpoint, process stays alive) alongside the original `R/S/Y` protocol used by `Slot`.

## Delivered block manifest

`JobQueue.submit(label, source, after=None, *, retain_manifest=False)` accepts the keyword-only flag. When enabled and the job reaches `done`, `JobQueue.manifest(label)` returns

```python
{"length": <bytes>, "chain": <rolling SHA-256 hex>, "blocks": [<SHA-256 of each 4 KiB block>, ...]}
```

Blocks are the job's sequential 4 KiB chunks with the final block shortened to the actual tail length; every digest is lowercase hex and the rolling chain uses the same `sha256(chain + block)` construction as the worker. The worker writes the manifest from the exact bytes it delivered, durably before the complete checkpoint, so the manifest survives a controller reopen and remains readable after the source file is deleted. Jobs that are not `done` (including pending/blocked/`input_changed`) or did not opt in return `None`; an unknown label raises `ValueError`. Calls to `Slot` and jobs submitted without the flag are unchanged (the worker's third argument is optional).

## Replica repair (`replica.py`)

`Replica(image)` wraps an existing regular image file (size equal to the manifest length, at most 64 MiB) inside its dedicated directory. Block numbers start at 0 and `read_block(index)` returns the current image block's bytes (short tail for the last block; `ValueError` out of range), lock-free and safe for concurrent readers while writes are serialized by an `flock`.

- `begin(manifest)` validates the fields, block count and image length (`ValueError` on any mismatch) and returns the ascending list of representative block numbers still to download. A mismatched position whose expected content already exists at any same-length, same-digest block of the pre-repair image is reused locally — even when that source position is itself pending repair (e.g. an `A/B` swap). Distinct missing contents are requested once, at the smallest target block number. Repeating `begin` with the same manifest returns the still-outstanding requests; a different active manifest raises `ValueError`.
- `put(index, data)` accepts only requested representative indices and verifies block length and SHA-256 (`ValueError` on failure, requests unchanged). A accepted content is staged for every target position it fills; repeating the same data is a durable no-op. Each accepted block is fsynced before the call returns, so SIGKILL of the writer afterwards loses nothing; sessions and staging are file-backed and may be driven by different processes in batches.
- `activate()` raises `RuntimeError` while blocks are missing; otherwise it materializes reuse blocks from the untouched image, verifies the rolling digest of the assembled result (`ValueError` on mismatch), and only then writes the corrected blocks into the image and fsyncs. Until activation succeeds the image path is never modified, so all readers keep seeing pre-repair bytes; a failed rolling check leaves the image untouched. Success writes a durable committed marker and removes staging, so reopened readers see the repaired image and later `begin`/`put`/`activate`/`abort` raise `RuntimeError`.
- `abort()` removes staging and the session without touching the image; `put`/`activate`/`abort` with no active task raise `RuntimeError`, and a fresh repair may start afterwards.

All auxiliary files (lock, session plan, per-target flat staging files, committed marker) live next to the image. Extra allocated space (`st_blocks * 512`, excluding the initial image) stays within `256 KiB + 256*N + 4096*D` for N blocks and D initially mismatched positions; the replica never holds image contents across calls. `test_replica.py` exercises the `A,B,C,C` / `B,A,X,X` acceptance flow with a SIGKILLed writer, the bad-chain failure and abort-restart, cross-process reads/batches and the space bound; `test_manifest.py` covers manifest persistence and kill/resume handoffs.

## Single-media-failure tolerant archive (`archive.py`)

`Archive(root, volumes, quota)` keeps backup content exclusively inside three dedicated media directories (fixed order, same per-volume byte `quota`); `root` is an existing local directory holding only trusted metadata (`index.json`, per-archive manifests, a lock). The library reopens with the same configuration while a volume is offline. All calls are serialized by an `flock`, writes are atomic temp-file + `fsync` replacements, and a reopen sweeps shards/manifests of stores that died before their index commit, so rejected or killed stores leave no fragments and consume neither name nor quota.

- `store(name, source, manifest)` takes a manifest in the delivered `{"length", "chain", "blocks"}` format and a regular file up to 64 MiB (empty files and short tails included). It verifies the file length, every block SHA-256 and the rolling `sha256(chain + block)` chain before admitting anything. Names are 1..64 ASCII alphanumerics and stored names can never be overwritten. All three volumes must be writable; otherwise `RuntimeError` is raised. Each archive reserves `4096 * ceil(N/2)` bytes per volume; the sum of reservations never exceeds `quota`, every shard stays within its reservation, and the logical size of all regular files in a media directory never exceeds the reserved total. Manifest/source/name problems raise `ValueError`; unavailable media or insufficient quota raise `RuntimeError`.
- Coding: with `h = ceil(N/2)`, blocks split into halves A and B (a missing B is zero). Volume 0 holds A, volume 1 holds B, volume 2 holds `C_j = A_j XOR B_j`, all in fixed 4096-byte strides; each shard is at most `h * 4096` bytes. Any two shards rebuild all N blocks (B = A XOR C, A = B XOR C), so losing one whole volume, an unreadable shard, or silently tampered shard bytes still restores the original file.
- `restore(name, destination)` rebuilds only from manifest-verified bytes: every candidate pair is decoded, each rebuilt block is checked against its manifest digest and the whole file against the rolling chain before anything touches the destination (an atomic replacement; a non-existent target is never partially created). Unknown names raise `ValueError`; fewer than two accessible volumes or data that cannot be verified raises `RuntimeError` with the target left byte-for-byte unchanged.

`test_archive.py` covers the full 12288-byte acceptance scenario (rejected bad-chain store, same-name retry, quota refusal, shard lengths, source deletion, reopen, every single-volume removal/tamper, two-volume refusal with target preservation, recovery after media return) plus empty files, odd block counts, validation, orphan reclamation, offline-volume operation and randomized 0..20-block layouts.

## Thin recovery clone and approved seal (`archive.py`)

`Archive.open_clone(base, overlay, *, dirty_limit)` starts a thin copy-on-write clone of a registered archive `base`. `overlay` must be an already-existing dedicated local directory outside the library root and all three media; the clone persists only its binding metadata (`clone.json`) and one file per overwritten block (`blocks/<index>.blk`). The base is never modified and opening the clone never reads the image: the base length, 4096-byte strides and shortened final tail are inherited from the committed index/manifest. Reopening with the same `(base, overlay, dirty_limit)` sees every returned write; a different bound base or `dirty_limit` raises `ValueError`. Illegal base/overlay/limit arguments raise `ValueError` (the limit is a non-bool `int` in `[0, block_count]`).

- `read_block(index)` returns the logical block (exact base block length). Overlay covers win. An uncovered block is read only from its own stripe: its direct encoded entry is checked against the trusted base manifest SHA-256, and a bad/missing direct entry is rebuilt from the other two entries of the same stripe (`A = B XOR C`, `B = A XOR C`, the absent final B is zero) and re-verified. Any block that stays verifiable is returned independently of damage in other stripes; an unverifiable block raises `RuntimeError`, and bad indices raise `ValueError`.
- `write_block(index, data)` accepts exactly `bytes` of the block's precise length (the short tail included); a damaged base block is no obstacle. Wrong index/length/type raise `ValueError`. `dirty_limit` bounds the number of distinct covered blocks: the first new cover past the limit raises `RuntimeError` while existing covers and the limit remain; rewriting an already covered block does not grow usage.
- `seal(name, *, expected_chain)` publishes the current logical image (overlay blocks plus verifiable base blocks, resolved in logical order) as a brand-new archive in the existing three-shard format with a fresh manifest and rolling `sha256(chain + block)` chain. `expected_chain` is the approver's independently computed 64-lowercase-hex digest of the approved target; format/name/conflict rules match `store` (`ValueError`), and a digest mismatch raises `ValueError` even when every block is readable. All three media receive full-stride shards under the unchanged per-volume reservation `4096 * ceil(N/2)`; insufficient quota, an unverifiable uncovered block, or a media read/write failure raises `RuntimeError`. Every failed seal rolls shards, manifest and index commit back completely: no name is registered, no quota is consumed, no new payload remains, and the overlay covers stay usable. A successful seal is immutable: later clone writes only touch the workspace, and deleting the overlay then removing any one medium still lets the original `Archive.restore` recover the sealed bytes including the short tail.
- The seal streams block by block with bounded buffers (per-seal cached stripe handles, no whole-image read or `mmap`); on a 64 MiB image the isolated `tracemalloc` peak of `seal` stays around 4 MiB, well under the 40 MiB budget. `test_clone_drill_local.py` mirrors the four-block two-stripe corruption acceptance (old `restore` failing while the clone reads healthy/rebuilt blocks), reopen repair, rejected unapproved chain, the one-block approved edit, injected shard-write/publish failures with rollback and same-name retry exhausting quota, post-seal rewrite + workspace deletion + per-medium rotation restore, binding/limit/validation rules, per-stripe isolation, empty/one-block layouts and the 64 MiB peak/read-back check; `clone_stress.py` (outside the package) randomized 60 layouts with one corrupted entry per stripe.

## Run locally

Python 3.9+ with the standard library. The demo hashes two synthetic files and runs a short urgent job while a longer job yields its slot.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
occupied=rejected checkpoint=4096 urgent=complete resumed=8192
```
