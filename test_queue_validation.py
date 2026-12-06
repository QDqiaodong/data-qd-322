"""Unit tests for registry validation, blocking rules and queue locking."""
import hashlib
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from slot import JobQueue, QueueBusy
from worker import CHUNK


def chain_of(data):
    chain = bytes(32)
    for offset in range(0, len(data), CHUNK):
        chain = hashlib.sha256(chain + data[offset:offset + CHUNK]).digest()
    return chain.hex()


class QueueValidation(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.source = self.root / 'data'
        self.source.write_bytes(b'hello queue')
        self.queue = JobQueue(self.root)
        self.addCleanup(self.queue.close)

    def tearDown(self):
        self._temp.cleanup()

    def test_label_rules(self):
        for bad in ('', 'a' * 65, 'has-dash', 'under_score', 'space x',
                    'héllo', 7, None):
            with self.assertRaises(ValueError):
                self.queue.submit(bad, self.source)
        self.queue.submit('a1B2', self.source)
        with self.assertRaises(ValueError):
            self.queue.submit('a1B2', self.source)
        self.assertEqual(self.queue.status('a1B2')[0], 'pending')

    def test_source_rules(self):
        directory = self.root / 'adir'
        directory.mkdir()
        missing = self.root / 'missing'
        with self.assertRaises(ValueError):
            self.queue.submit('d1', directory)
        with self.assertRaises(ValueError):
            self.queue.submit('d2', missing)
        huge = self.root / 'huge'
        with huge.open('wb') as out:
            out.truncate(64 * 1024 * 1024 + 1)
        with self.assertRaises(ValueError):
            self.queue.submit('d3', huge)
        # Exactly 64 MiB is accepted.
        with huge.open('wb') as out:
            out.truncate(64 * 1024 * 1024)
        self.queue.submit('ok64', huge)

    def test_unknown_status_label(self):
        with self.assertRaises(ValueError):
            self.queue.status('ghost')

    def test_dependency_validation(self):
        self.queue.submit('base', self.source)
        with self.assertRaises(ValueError):
            self.queue.submit('badhex', self.source, after={'base': 'z' * 64})
        with self.assertRaises(ValueError):
            self.queue.submit('short', self.source, after={'base': 'ab'})
        with self.assertRaises(ValueError):
            self.queue.submit('upper', self.source,
                              after={'base': 'A' * 64})
        with self.assertRaises(ValueError):
            self.queue.submit('unknown', self.source, after={'nope': 'f' * 64})
        with self.assertRaises(ValueError):
            self.queue.submit('badtype', self.source, after=[('base', 'f' * 64)])
        # A rejected registration does not consume a slot in the order.
        self.assertEqual(self.queue.status('base')[0], 'pending')
        registry = (self.root / 'registry.json').read_text()
        self.assertNotIn('badhex', registry)

    def test_at_most_eight_dependencies(self):
        labels = []
        for index in range(8):
            label = 'dep%d' % index
            labels.append(label)
            self.queue.submit(label, self.source)
        after = {label: '0' * 64 for label in labels}
        with self.assertRaises(ValueError):
            self.queue.submit('nine', self.source,
                              after=dict(after, extra='1' * 64))
        self.queue.submit('eight', self.source, after=after)

    def test_cap_of_64_jobs(self):
        for index in range(64):
            self.queue.submit('job%02d' % index, self.source)
        with self.assertRaises(ValueError):
            self.queue.submit('overflow', self.source)

    def test_done_result_survives_later_input_change(self):
        data = b'stable bytes'
        self.source.write_bytes(data)
        self.queue.submit('keep', self.source)
        self.assertEqual(self.queue.run_one(), 'keep')
        expected = ('done', len(data), chain_of(data))
        self.assertEqual(self.queue.status('keep'), expected)
        self.source.write_bytes(b'mutated after delivery')
        self.assertEqual(self.queue.status('keep'), expected)

    def test_chain_mismatch_blocks_and_propagates(self):
        data = b'upstream bytes'
        self.source.write_bytes(data)
        self.queue.submit('up', self.source)
        mid_file = self.root / 'mid'
        tip_file = self.root / 'tip'
        mid_file.write_bytes(b'mid bytes')
        tip_file.write_bytes(b'tip bytes')
        self.queue.submit('mid', mid_file,
                          after={'up': 'f' * 64})
        self.queue.submit('tip', tip_file,
                          after={'mid': chain_of(b'mid bytes')})

        self.assertEqual(self.queue.run_one(), 'up')
        # The mismatch is judged as soon as the upstream result is known.
        self.assertEqual(self.queue.status('mid'), ('blocked', None, None))
        self.assertEqual(self.queue.status('tip'), ('blocked', None, None))
        self.assertIsNone(self.queue.run_one())

    def test_matching_chain_runs_in_order(self):
        data = b'upstream bytes'
        self.source.write_bytes(data)
        expected = chain_of(data)
        self.queue.submit('up', self.source)
        second = self.root / 'second'
        second.write_bytes(b'second bytes')
        self.queue.submit('second', second, after={'up': expected})

        self.assertEqual(self.queue.run_one(), 'up')
        self.assertEqual(self.queue.run_one(), 'second')
        self.assertEqual(self.queue.status('second'),
                         ('done', len(b'second bytes'), chain_of(b'second bytes')))

    def test_input_changed_dependency_blocks_downstream(self):
        data = b'will change'
        self.source.write_bytes(data)
        self.queue.submit('chg', self.source)
        other = self.root / 'other'
        other.write_bytes(b'dependent file')
        self.queue.submit('dep', other, after={'chg': chain_of(data)})
        self.source.write_bytes(b'already changed')
        self.assertEqual(self.queue.run_one(), 'chg')
        self.assertEqual(self.queue.status('chg'), ('input_changed', None, None))
        self.assertEqual(self.queue.status('dep'), ('blocked', None, None))
        self.assertIsNone(self.queue.run_one())

    def test_queue_busy_while_slot_is_held(self):
        import threading
        import time

        data = b'x' * (3 * CHUNK)
        self.source.write_bytes(data)
        self.queue.submit('long', self.source)
        other = JobQueue(self.root)
        self.addCleanup(other.close)
        seen_busy = threading.Event()
        release = threading.Event()

        def park(event, label, position, pid):
            if event == 'progress' and position == CHUNK:
                # While this callback holds the slot, a second controller in
                # another thread must be refused.
                try:
                    other.run_one()
                except QueueBusy:
                    seen_busy.set()
                release.set()

        result = []

        def drive():
            result.append(self.queue.run_one(observe=park))

        thread = threading.Thread(target=drive)
        thread.start()
        self.assertTrue(release.wait(10))
        self.assertTrue(seen_busy.wait(1))
        thread.join(10)
        self.assertEqual(result, ['long'])
        # After run_one returns the slot is released again.
        self.assertIsNone(other.run_one())

    def test_empty_queue_returns_none(self):
        self.assertIsNone(self.queue.run_one())

    def test_reopen_sees_persisted_state(self):
        data = b'persisted payload'
        self.source.write_bytes(data)
        self.queue.submit('persist', self.source)
        self.queue.run_one()
        reopened = JobQueue(self.root)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.status('persist'),
                         ('done', len(data), chain_of(data)))
        with self.assertRaises(ValueError):
            reopened.status('never')


if __name__ == '__main__':
    unittest.main()
