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
