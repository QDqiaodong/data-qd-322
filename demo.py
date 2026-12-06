import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory

from slot import Slot, WorkerFailed
from worker import CHUNK


def exercise(root):
    low, high = root / 'low', root / 'high'
    low.write_bytes(b'a' * CHUNK + b'b' * CHUNK)
    high.write_bytes(b'urgent')
    slot = Slot(root)
    try:
        slot.start(low, 'background')
        assert not slot.step()
        try:
            slot.start(high, 'urgent')
        except WorkerFailed:
            pass
        else:
            raise AssertionError('the existing process did not hold the slot')
        partial = slot.checkpoint_and_release()
        slot.start(high, 'urgent')
        assert slot.step()
        foreground = slot.checkpoint_and_release()
        slot.start(low, 'background')
        assert slot.step()
        resumed = slot.checkpoint_and_release()
        return partial, foreground, resumed
    finally:
        slot.close()


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        partial, foreground, resumed = exercise(Path(temp))
        planned = hashlib.sha256(bytes.fromhex(partial['chain']) + b'b' * CHUNK).hexdigest()
        assert not partial['complete'] and partial['position'] == CHUNK
        assert foreground['complete'] and resumed['complete'] and resumed['chain'] == planned
        print('occupied=rejected checkpoint=4096 urgent=complete resumed=8192')
