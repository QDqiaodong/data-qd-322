"""Cooperative file digest worker with a durable progress record."""
import hashlib
import json
import os
import sys
from pathlib import Path


CHUNK = 4096


def write_state(state, identity, position, chain, complete):
    temporary = state.with_suffix('.tmp')
    with temporary.open('w') as out:
        json.dump({'source': identity, 'position': position, 'chain': chain.hex(),
                   'complete': complete}, out)
        out.flush()
        os.fsync(out.fileno())
    temporary.replace(state)
    try:
        directory = os.open(str(state.parent), os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except OSError:
        pass


def write_manifest(path, length, chain, blocks):
    """Atomically persist the per-block digests of the delivered bytes."""
    temporary = path.with_name(path.name + '.tmp')
    with temporary.open('w') as out:
        json.dump({'length': length, 'chain': chain.hex(), 'blocks': blocks}, out)
        out.flush()
        os.fsync(out.fileno())
    temporary.replace(path)
    try:
        directory = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except OSError:
        pass


def process(source, state, manifest_path=None):
    data = source.read_bytes()
    identity = hashlib.sha256(data).hexdigest()
    position, chain = 0, bytes(32)
    # Block digests of the bytes this worker actually delivered.  The worker
    # already holds the whole source, so keeping N digests is cheap; on resume
    # they are reconstructed from the prefix covered by the saved position.
    block_hashes = []
    if state.exists():
        saved = json.loads(state.read_text())
        if saved['source'] != identity:
            return 3
        position, chain = saved['position'], bytes.fromhex(saved['chain'])
        if manifest_path is not None:
            for offset in range(0, position, CHUNK):
                block_hashes.append(
                    hashlib.sha256(data[offset:offset + CHUNK]).hexdigest())
    sys.stdout.buffer.write(b'R')
    sys.stdout.buffer.flush()
    while True:
        command = sys.stdin.buffer.read(1)
        if not command:
            return 4
        if command == b'Y':
            complete = position == len(data)
            # The manifest must be durable before the complete checkpoint that
            # makes a controller finalize the job on a later reopen.
            if manifest_path is not None and complete:
                write_manifest(Path(manifest_path), len(data), chain, block_hashes)
            write_state(state, identity, position, chain, complete)
            return 0
        if command == b'C':
            # Durable checkpoint that keeps the worker alive and holding the slot.
            complete = position == len(data)
            if manifest_path is not None and complete:
                write_manifest(Path(manifest_path), len(data), chain, block_hashes)
            write_state(state, identity, position, chain, complete)
            sys.stdout.buffer.write(b'K')
            sys.stdout.buffer.flush()
            continue
        if command != b'S':
            return 5
        part = data[position:position + CHUNK]
        if part:
            chain = hashlib.sha256(chain + part).digest()
            position += len(part)
            if manifest_path is not None:
                block_hashes.append(hashlib.sha256(part).hexdigest())
        sys.stdout.buffer.write(b'D' if position == len(data) else b'M')
        sys.stdout.buffer.flush()


if __name__ == '__main__':
    manifest = Path(sys.argv[3]) if len(sys.argv) > 3 else None
    raise SystemExit(process(Path(sys.argv[1]), Path(sys.argv[2]), manifest))
