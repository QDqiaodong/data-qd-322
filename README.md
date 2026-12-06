# Cooperative checkpoint and slot handoff

`Slot` starts one subprocess at a time. Each `step()` hashes the next 4 KiB input chunk into a rolling SHA-256 chain. `checkpoint_and_release()` asks the child to file-sync and replace its progress record, then waits for the process to exit before yielding the slot. The same label resumes from that record when the bytes match the stored source identity. The caller chooses which job starts next. Use one slot controller per working directory, stable input, and labels unique to jobs. The worker reads the input into memory. The checkpoint covers cooperating process exits, without a parent-directory sync or durable job queue. `demo.py` uses POSIX pipes.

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
