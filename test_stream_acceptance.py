"""Acceptance tests for block-uploaded streams sharing the JobQueue slot."""
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from slot import JobQueue, QueueBusy, StreamFull

ROOT = Path(__file__).resolve().parent
CONTROLLER = ROOT / 'queue_ctl.py'
BLOCK = 4096


def blocks_of(data):
    return [data[o:o + BLOCK] for o in range(0, len(data), BLOCK)]


def chain_of(blocks):
    chain = bytes(32)
    for block in blocks:
        chain = hashlib.sha256(chain + block).digest()
    return chain


def manifest_of(data):
    blocks = blocks_of(data)
    chain = chain_of(blocks)
    return {'length': len(data),
            'blocks': [hashlib.sha256(b).hexdigest() for b in blocks],
            'chain': chain.hex()}, blocks, chain


def read_events(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def wait_event(path, predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while True:
        for event in read_events(path):
            if predicate(event):
                return event
        if time.monotonic() > deadline:
            raise AssertionError('matching event never appeared in %s' % path)
        time.sleep(0.03)


def proc_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def wait_dead(pid, timeout=10):
    deadline = time.monotonic() + timeout
    while proc_alive(pid):
        if time.monotonic() > deadline:
            raise AssertionError('pid %d did not exit' % pid)
        time.sleep(0.02)


class StreamAcceptance(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.root = self.temp / 'queue'
        self.root.mkdir()
        self.ctl = self.temp / 'ctl'
        self.ctl.mkdir()
        self.events = self.ctl / 'events'
        self.progress_gate = self.ctl / 'progress_stop'
        self.ready_gate = self.ctl / 'ready_stop'
        self.stop = self.ctl / 'stop'
        self._procs = []
        self._queues = []

        # Five blocks, the last one a short tail.
        self.data = bytes((i * 31 + 7) & 0xFF for i in range(4 * BLOCK + 33))
        self.manifest, self.blocks, self.chain = manifest_of(self.data)
        self.assertEqual(len(self.blocks), 5)
        self.assertEqual(len(self.blocks[-1]), 33)

    def tearDown(self):
        for proc in self._procs:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            proc.stdout.close()
            proc.stderr.close()
        for queue in self._queues:
            queue.close()
        self._temp.cleanup()

    def queue(self):
        queue = JobQueue(self.root)
        self._queues.append(queue)
        return queue

    def start_controller(self):
        proc = subprocess.Popen(
            [sys.executable, '-I', '-B', str(CONTROLLER),
             str(self.root), str(self.ctl)],
            cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self._procs.append(proc)
        return proc

    def test_block_upload_handoff_acceptance(self):
        queue = self.queue()
        legacy_src = self.root / 'legacy-src'
        legacy_src.write_bytes(b'legacy job bytes')
        queue.submit_stream('alpha', self.manifest, ahead=2)
        queue.submit('legacy', legacy_src)

        # Blocks 1 and 2 are received twice in the same order; only block 0 is
        # ever uploaded once.
        for _ in range(2):
            self.assertIn(queue.put_block('alpha', 1, self.blocks[1]),
                          (True, False))
            self.assertIn(queue.put_block('alpha', 2, self.blocks[2]),
                          (True, False))
        self.assertEqual(queue.put_block('alpha', 1, self.blocks[1]), False)
        self.assertEqual(queue.put_block('alpha', 2, self.blocks[2]), False)

        # Block 3 is beyond the 0..2 window while nothing was consumed.
        with self.assertRaises(StreamFull):
            queue.put_block('alpha', 3, self.blocks[3])

        # While block 0 is missing the stream cannot run: the later,
        # independent file job gets the slot instead.
        self.assertEqual(queue.run_one(), 'legacy')
        self.assertEqual(queue.status('legacy')[0], 'done')

        # The window is full of {1, 2} but the first-unconsumed block 0 fits.
        self.assertEqual(queue.put_block('alpha', 0, self.blocks[0]), True)
        # A rejected upload leaves no receipt behind.
        with self.assertRaises(StreamFull):
            queue.put_block('alpha', 3, self.blocks[3])

        # Drive the stream and park inside the first progress callback.
        self.progress_gate.touch()
        driver = self.start_controller()
        event = wait_event(
            self.events,
            lambda e: e['event'] == 'progress' and e['label'] == 'alpha'
            and e['position'] == BLOCK)
        # Streams have no digest subprocess.
        self.assertIsNone(event['pid'])

        # A second process can inspect the checkpoint and upload an in-window
        # block, but it cannot steal the occupied slot.
        peer = self.queue()
        position, digest = peer.stream_checkpoint('alpha')
        self.assertEqual(position, BLOCK)
        # Independently recomputed rolling digest of the first block.
        self.assertEqual(digest, hashlib.sha256(
            bytes(32) + self.blocks[0]).hexdigest())
        # Consuming block 0 shifted the window to 1..3: block 3 now fits.
        self.assertEqual(peer.put_block('alpha', 3, self.blocks[3]), True)
        with self.assertRaises(QueueBusy):
            peer.run_one()

        # SIGKILL the driver inside the callback.
        driver.send_signal(signal.SIGKILL)
        driver.wait()

        # Reopen: consumption resumes from the durable 4096 position, so the
        # next reported position is 8192 with no retransmission.  The run
        # consumes through block 3 and yields at the still-missing tail.
        self.progress_gate.unlink()
        reopened = self.start_controller()
        ret = wait_event(self.events, lambda e: e['event'] == 'return')
        self.assertEqual(ret['label'], 'alpha')
        reopened.wait(20)
        positions = [(e['event'], e['position'])
                     for e in read_events(self.events)
                     if e.get('label') == 'alpha' and e['event'] != 'return']
        self.assertEqual(positions, [
            ('progress', BLOCK),
            ('progress', 2 * BLOCK),
            ('progress', 3 * BLOCK),
            ('progress', 4 * BLOCK),
        ])
        self.assertEqual(queue.stream_checkpoint('alpha')[0], 4 * BLOCK)

        # The missing tail makes alpha give the slot back; nothing else is
        # runnable (legacy already finished).
        self.assertEqual(queue.status('alpha')[0], 'pending')
        self.assertIsNone(queue.run_one())

        # Deliver the short tail: the stream completes and the independently
        # computed checkpoint and manifest become queryable.
        self.assertEqual(queue.put_block('alpha', 4, self.blocks[4]), True)
        self.assertEqual(queue.run_one(), 'alpha')
        self.assertEqual(queue.status('alpha'),
                         ('done', len(self.data), self.chain.hex()))
        self.assertEqual(queue.stream_checkpoint('alpha'),
                         (len(self.data), self.chain.hex()))
        self.assertEqual(queue.manifest('alpha'), self.manifest)

        # Retransmitted blocks keep their receipts after completion.
        self.assertEqual(queue.put_block('alpha', 0, self.blocks[0]), False)
        self.assertEqual(queue.put_block('alpha', 4, self.blocks[4]), False)
        # An invalid payload is still a ValueError even on a terminal stream.
        with self.assertRaises(ValueError):
            queue.put_block('alpha', 3, b'')

        # A dependent job only becomes eligible after the successful delivery.
        child_src = self.root / 'child-src'
        child_src.write_bytes(b'dependent bytes')
        queue.submit('child', child_src, after={'alpha': self.chain.hex()})
        self.assertEqual(queue.run_one(), 'child')
        self.assertEqual(queue.status('child')[0], 'done')

        # No payload remains under the queue root.
        payload_dir = self.root / 'stream-payload' / 'alpha'
        self.assertEqual(
            [p for p in payload_dir.iterdir() if p.is_file()], [])

    def test_wrong_rolling_chain_never_delivers(self):
        # Same per-block digests, but a rolling digest that cannot match.
        bad_manifest = dict(self.manifest, chain='f' * 64)
        queue = self.queue()
        queue.submit_stream('broken', bad_manifest, ahead=2)
        child_src = self.root / 'child-src'
        child_src.write_bytes(b'dependent bytes')
        queue.submit('child', child_src,
                     after={'broken': self.chain.hex()})

        queue.put_block('broken', 0, self.blocks[0])
        queue.put_block('broken', 1, self.blocks[1])
        queue.put_block('broken', 2, self.blocks[2])
        self.assertEqual(queue.run_one(), 'broken')
        self.assertEqual(queue.status('broken')[0], 'pending')

        queue.put_block('broken', 3, self.blocks[3])
        queue.put_block('broken', 4, self.blocks[4])
        # The final block verifies per-block but the rolling chain mismatches.
        self.assertEqual(queue.run_one(), 'broken')
        self.assertEqual(queue.status('broken'), ('bad_chain', None, None))
        self.assertIsNone(queue.manifest('broken'))

        # No ready event is ever emitted and dependents stay blocked.
        self.assertFalse(any(e.get('event') == 'ready'
                             for e in read_events(self.events)))
        self.assertEqual(queue.status('child'), ('blocked', None, None))
        self.assertIsNone(queue.run_one())

        # All blocks were consumed before the final chain check, so their
        # receipts survive and legal retransmits stay idempotent False.
        for index in range(len(self.blocks)):
            self.assertEqual(
                queue.put_block('broken', index, self.blocks[index]), False)
        payload_dir = self.root / 'stream-payload' / 'broken'
        self.assertEqual(
            sum(p.stat().st_size for p in payload_dir.rglob('*')
                if p.is_file()), 0)

    def test_terminal_blocked_stream_rejects_unreceived_blocks(self):
        # A dependency failure makes the stream terminal before any block can
        # be consumed; its window never opens for new blocks.
        source = self.root / 'up'
        source.write_bytes(b'upstream')
        queue = self.queue()
        queue.submit('up', source)
        queue.submit_stream('blocked', self.manifest, ahead=2,
                            after={'up': 'f' * 64})
        self.assertEqual(queue.run_one(), 'up')
        self.assertEqual(queue.status('blocked'), ('blocked', None, None))
        with self.assertRaises(RuntimeError):
            queue.put_block('blocked', 0, self.blocks[0])


class StreamValidation(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.queue = JobQueue(self.root)
        self.addCleanup(self.queue.close)
        self.data = bytes((i * 11 + 1) & 0xFF for i in range(2 * BLOCK + 5))
        self.manifest, self.blocks, self.chain = manifest_of(self.data)

    def tearDown(self):
        self._temp.cleanup()

    def test_submit_stream_validation(self):
        for bad_label in ('', 'a' * 65, 'has-dash', 7, None):
            with self.assertRaises(ValueError):
                self.queue.submit_stream(bad_label, self.manifest, ahead=1)
        for bad_ahead in (0, 9, -1, True, False, 1.0, '1', None):
            with self.assertRaises(ValueError):
                self.queue.submit_stream(
                    'a%d' % id(bad_ahead), self.manifest, ahead=bad_ahead)
        bad_manifests = [
            dict(self.manifest, length=0),
            dict(self.manifest, length=64 * 1024 * 1024 + 1),
            dict(self.manifest, length=True),
            dict(self.manifest, blocks=self.manifest['blocks'][:-1]),
            dict(self.manifest, blocks=[b.hex() for b in self.blocks]),
            dict(self.manifest, blocks=self.manifest['blocks']
                 + ['0' * 64]),
            dict(self.manifest, chain='F' + '0' * 63),
            dict(self.manifest, chain='0' * 63),
            {'length': self.manifest['length'],
             'blocks': self.manifest['blocks']},
            'not-a-dict',
        ]
        for bad in bad_manifests:
            with self.assertRaises(ValueError):
                self.queue.submit_stream(
                    'm%d' % id(bad), bad, ahead=1)
        # Rejected registrations leave no trace.
        registry_path = self.root / 'registry.json'
        if registry_path.exists():
            registry = json.loads(registry_path.read_text())
            self.assertEqual(registry['order'], [])

    def test_dependencies_and_caps_are_shared_with_file_jobs(self):
        source = self.root / 'src'
        source.write_bytes(b'upstream')
        self.queue.submit('up', source)
        with self.assertRaises(ValueError):
            self.queue.submit_stream('bad', self.manifest, ahead=1,
                                     after={'nope': 'f' * 64})
        with self.assertRaises(ValueError):
            self.queue.submit_stream('bad', self.manifest, ahead=1,
                                     after={'up': 'Z' * 64})
        self.queue.submit_stream('s', self.manifest, ahead=1,
                                 after={'up': chain_of(blocks_of(b'upstream')).hex()})
        # Labels are unique across both job kinds.
        with self.assertRaises(ValueError):
            self.queue.submit_stream('up', self.manifest, ahead=1)
        for index in range(62):
            self.queue.submit_stream('s%02d' % index, self.manifest, ahead=1)
        with self.assertRaises(ValueError):
            self.queue.submit_stream('overflow', self.manifest, ahead=1)

    def test_put_block_validation(self):
        self.queue.submit_stream('s', self.manifest, ahead=1)
        source = self.root / 'file'
        source.write_bytes(b'file job')
        self.queue.submit('filejob', source)

        with self.assertRaises(ValueError):
            self.queue.put_block('filejob', 0, self.blocks[0])
        with self.assertRaises(ValueError):
            self.queue.put_block('ghost', 0, self.blocks[0])
        for bad_index in (-1, len(self.blocks), True, '0', 1.0):
            with self.assertRaises(ValueError):
                self.queue.put_block('s', bad_index, self.blocks[0])
        with self.assertRaises(ValueError):
            self.queue.put_block('s', 0, self.blocks[0][:-1])  # wrong length
        wrong = bytes((c + 1) & 0xFF for c in self.blocks[0])
        with self.assertRaises(ValueError):
            self.queue.put_block('s', 0, wrong)  # digest mismatch
        with self.assertRaises(ValueError):
            self.queue.put_block('s', 0, 'not bytes')
        # The tail must use its actual (short) length.
        tail_index = len(self.blocks) - 1
        with self.assertRaises(ValueError):
            self.queue.put_block('s', tail_index, b'x' * BLOCK)

        # First legal receipt is True, every legal retransmit is False.
        self.assertTrue(self.queue.put_block('s', 0, self.blocks[0]))
        self.assertFalse(self.queue.put_block('s', 0, self.blocks[0]))
        # A rejected block must not create a receipt.
        with self.assertRaises(StreamFull):
            self.queue.put_block('s', 2, self.blocks[2])
        with self.assertRaises(ValueError):
            self.queue.put_block('s', 1, wrong)

    def test_checkpoint_initial_value_and_label_rules(self):
        with self.assertRaises(ValueError):
            self.queue.stream_checkpoint('missing')
        self.queue.submit_stream('s', self.manifest, ahead=1)
        self.assertEqual(self.queue.stream_checkpoint('s'),
                         (0, '0' * 64))
        source = self.root / 'src'
        source.write_bytes(b'file')
        self.queue.submit('f', source)
        with self.assertRaises(ValueError):
            self.queue.stream_checkpoint('f')

    def test_payload_space_never_exceeds_window_budget(self):
        # A full-block stream so the budget is reached exactly.
        data = bytes((i * 7 + 5) & 0xFF for i in range(4 * BLOCK))
        manifest, blocks, _ = manifest_of(data)
        self.queue.submit_stream('s', manifest, ahead=2)
        budget = BLOCK * 3
        for index in range(3):
            self.assertTrue(self.queue.put_block('s', index, blocks[index]))
            used = sum(p.stat().st_size
                       for p in (self.root / 'stream-payload').rglob('*')
                       if p.is_file())
            self.assertLessEqual(used, budget)
        self.assertEqual(used, budget)

        # A leftover temporary file is swept on the next intake and never
        # counts against the budget twice.
        payload_dir = self.root / 'stream-payload' / 's'
        leftover = payload_dir / '00000000.blk.tmp'
        leftover.write_bytes(b'z' * BLOCK)
        self.queue.run_one()  # consumes block 0 and sweeps
        self.assertFalse(leftover.exists())
        used = sum(p.stat().st_size
                   for p in (self.root / 'stream-payload').rglob('*')
                   if p.is_file())
        self.assertLessEqual(used, budget)

    def test_stream_with_missing_prefix_yields_and_resumes(self):
        self.queue.submit_stream('s', self.manifest, ahead=2)
        other_src = self.root / 'other'
        other_src.write_bytes(b'other job')
        self.queue.submit('other', other_src)
        # Only out-of-order blocks are present: the stream is not runnable, so
        # the independent file job registered after it takes the slot.
        self.assertTrue(self.queue.put_block('s', 1, self.blocks[1]))
        self.assertTrue(self.queue.put_block('s', 2, self.blocks[2]))
        self.assertEqual(self.queue.run_one(), 'other')
        # With no other runnable job left, an unrunnable stream yields None.
        self.assertIsNone(self.queue.run_one())
        # Once block 0 arrives the earlier-registered stream goes first and
        # consumes the whole received prefix through its short tail.
        self.assertTrue(self.queue.put_block('s', 0, self.blocks[0]))
        self.assertEqual(self.queue.run_one(), 's')
        position, _ = self.queue.stream_checkpoint('s')
        self.assertEqual(position, 2 * BLOCK + len(self.blocks[2]))
        self.assertEqual(self.queue.status('s')[0], 'done')
        # No other job remains.
        self.assertIsNone(self.queue.run_one())


if __name__ == '__main__':
    unittest.main(verbosity=2)
