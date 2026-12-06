"""Cooperative file digest worker with a durable progress record."""
import hashlib
import json
import os
import sys
from pathlib import Path


CHUNK = 4096


def process(source, state):
    data = source.read_bytes()
    identity = hashlib.sha256(data).hexdigest()
    position, chain = 0, bytes(32)
    if state.exists():
        saved = json.loads(state.read_text())
        if saved['source'] != identity:
            return 3
        position, chain = saved['position'], bytes.fromhex(saved['chain'])
    sys.stdout.buffer.write(b'R')
    sys.stdout.buffer.flush()
    while True:
        command = sys.stdin.buffer.read(1)
        if not command:
            return 4
        if command == b'Y':
            temporary = state.with_suffix('.tmp')
            with temporary.open('w') as out:
                json.dump({'source': identity, 'position': position, 'chain': chain.hex(),
                           'complete': position == len(data)}, out)
                out.flush()
                os.fsync(out.fileno())
            temporary.replace(state)
            return 0
        if command != b'S':
            return 5
        part = data[position:position + CHUNK]
        if part:
            chain = hashlib.sha256(chain + part).digest()
            position += len(part)
        sys.stdout.buffer.write(b'D' if position == len(data) else b'M')
        sys.stdout.buffer.flush()


if __name__ == '__main__':
    raise SystemExit(process(Path(sys.argv[1]), Path(sys.argv[2])))
