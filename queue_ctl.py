"""Test-only queue controller driven through control files.

The controller runs a single ``run_one`` and appends every observation to a
JSON-lines event file.  Gate files let tests park the process inside a
callback so that another controller (or SIGKILL) can be exercised.
"""
import json
import os
import sys
import time
from pathlib import Path

# -I/isolated mode does not put the script directory on sys.path.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from slot import JobQueue, QueueBusy


def main():
    root = Path(sys.argv[1])
    ctl_dir = Path(sys.argv[2])
    event_file = ctl_dir / 'events'
    stop_file = ctl_dir / 'stop'
    progress_gate = ctl_dir / 'progress_stop'
    ready_gate = ctl_dir / 'ready_stop'

    def log(event):
        with event_file.open('a') as out:
            out.write(json.dumps(event) + '\n')
            out.flush()
            os.fsync(out.fileno())

    def observe(event, label, position, pid):
        log({'event': event, 'label': label, 'position': position, 'pid': pid})
        gate = progress_gate if event == 'progress' else ready_gate
        if gate.exists():
            while not stop_file.exists():
                time.sleep(0.02)

    queue = JobQueue(root)
    try:
        label = queue.run_one(observe=observe)
    except QueueBusy:
        log({'event': 'busy'})
        return 0
    finally:
        queue.close()
    log({'event': 'return', 'label': label})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
