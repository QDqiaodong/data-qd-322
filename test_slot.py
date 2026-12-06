import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from slot import Slot, WorkerFailed
from worker import CHUNK


class SlotTests(unittest.TestCase):
    def test_real_process_yields_slot_and_resumes_from_checkpoint(self):
        with TemporaryDirectory() as temp:
            partial, urgent, resumed = exercise(Path(temp))
            self.assertEqual(partial['position'], CHUNK)
            self.assertTrue(urgent['complete'])
            self.assertEqual(resumed['position'], 2 * CHUNK)
            self.assertEqual(resumed['chain'], hashlib.sha256(bytes.fromhex(partial['chain']) + b'b' * CHUNK).hexdigest())

    def test_worker_refuses_to_resume_changed_input(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / 'data'
            source.write_bytes(b'old')
            slot = Slot(root)
            try:
                slot.start(source, 'job')
                slot.checkpoint_and_release()
                source.write_bytes(b'new')
                with self.assertRaises(WorkerFailed):
                    slot.start(source, 'job')
                slot.start(source, 'newjob')
                self.assertTrue(slot.step())
            finally:
                slot.close()
