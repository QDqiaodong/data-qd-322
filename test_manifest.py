"""Tests for JobQueue.submit(retain_manifest=...) and JobQueue.manifest()."""
import hashlib
import json
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from slot import JobQueue
from worker import CHUNK

ROOT = Path(__file__).resolve().parent
CONTROLLER = ROOT / 'queue_ctl.py'


def chain_of(data):
    chain = bytes(32)
    for offset in range(0, len(data), CHUNK):
        chain = hashlib.sha256(chain + data[offset:offset + CHUNK]).digest()
    return chain.hex()


def blocks_of(data):
    return [hashlib.sha256(data[o:o + CHUNK]).hexdigest()
            for o in range(0, len(data), CHUNK)]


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
        import os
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


class ManifestQueueTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.root = self.temp / 'queue'
        self.root.mkdir()
        self.ctl = self.temp / 'ctl'
        self.ctl.mkdir()
        self.events = self.ctl / 'events'
        self.ready_gate = self.ctl / 'ready_stop'
        self._procs = []
        self._queues = []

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
            [sys.executable, '-I', '-B', str(CONTROLLER), str(self.root),
             str(self.ctl)],
            cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self._procs.append(proc)
        return proc

    def test_manifest_structure_persistence_and_default_off(self):
        data = b'M' * CHUNK + b'N' * CHUNK + b'only-seven'  # short tail
        source = self.temp / 'source.bin'
        source.write_bytes(data)

        queue = self.queue()
        queue.submit('kept', source, retain_manifest=True)
        queue.submit('plain', source)
        self.assertIsNone(queue.manifest('kept'))
        self.assertIsNone(queue.manifest('plain'))
        self.assertEqual(queue.run_one(), 'kept')
        self.assertEqual(queue.run_one(), 'plain')

        manifest = queue.manifest('kept')
        self.assertEqual(set(manifest), {'length', 'chain', 'blocks'})
        self.assertEqual(manifest['length'], len(data))
        self.assertEqual(manifest['chain'], chain_of(data))
        self.assertEqual(manifest['blocks'], blocks_of(data))
        self.assertEqual(len(manifest['blocks']), 3)
        for digest in manifest['blocks']:
            self.assertRegex(digest, r'^[0-9a-f]{64}$')

        # Opt-out jobs keep the old behavior: no manifest is offered.
        self.assertIsNone(queue.manifest('plain'))

        # Unknown labels (including malformed ones) raise ValueError.
        with self.assertRaises(ValueError):
            queue.manifest('ghost')
        with self.assertRaises(ValueError):
            queue.manifest('bad-label!')

        # The source may be deleted and the queue reopened: the manifest is a
        # self-contained artifact of the delivered bytes.
        source.unlink()
        reopened = JobQueue(self.root)
        self._queues.append(reopened)
        self.assertEqual(reopened.manifest('kept'), manifest)
        state, length, chain = reopened.status('kept')
        self.assertEqual((state, length, chain),
                         ('done', len(data), chain_of(data)))

    def test_reject_non_boolean_retain_flag(self):
        source = self.temp / 's'
        source.write_bytes(b'x')
        queue = self.queue()
        with self.assertRaises(ValueError):
            queue.submit('badflag', source, retain_manifest=1)
        self.assertNotIn('badflag', queue._load_registry()['jobs'])

    def test_manifest_survives_progress_kill_and_resume(self):
        data = b'R' * CHUNK + b'S' * CHUNK + b'T' * CHUNK + b'final-tail'
        source = self.temp / 'resume-source.bin'
        source.write_bytes(data)
        queue = self.queue()
        queue.submit('resumeman', source, retain_manifest=True)

        progress_gate = self.ctl / 'progress_stop'
        progress_gate.touch()
        first = self.start_controller()
        progress = wait_event(
            self.events,
            lambda e: e['event'] == 'progress' and e['label'] == 'resumeman'
            and e['position'] == CHUNK)
        worker_pid = progress['pid']
        self.assertTrue(proc_alive(worker_pid))

        first.send_signal(9)
        first.wait()
        wait_dead(worker_pid)
        progress_gate.unlink()

        second = self.start_controller()
        wait_event(self.events,
                   lambda e: e['event'] == 'return' and e['label'] == 'resumeman')
        second.wait(timeout=20)

        manifest = queue.manifest('resumeman')
        self.assertEqual(manifest['length'], len(data))
        self.assertEqual(manifest['chain'], chain_of(data))
        self.assertEqual(manifest['blocks'], blocks_of(data))
        self.assertEqual(len(manifest['blocks']), 4)
        source.unlink()
        reopened = JobQueue(self.root)
        self._queues.append(reopened)
        self.assertEqual(reopened.manifest('resumeman'), manifest)

    def test_manifest_durable_when_controller_killed_at_ready(self):
        data = b'P' * CHUNK + b'Q' * CHUNK + b'tail-bytes'
        source = self.temp / 'kill-source.bin'
        source.write_bytes(data)
        queue = self.queue()
        queue.submit('killman', source, retain_manifest=True)

        # Park the first controller inside the ready callback, which runs after
        # the final durable checkpoint (and the manifest) were written.
        self.ready_gate.touch()
        first = self.start_controller()
        ready = wait_event(self.events,
                           lambda e: e['event'] == 'ready'
                           and e['label'] == 'killman')
        self.assertEqual(ready['position'], len(data))
        worker_pid = ready['pid']
        self.assertTrue(proc_alive(worker_pid))

        manifest_file = self.root / 'jobs' / 'killman.manifest.json'
        deadline = time.monotonic() + 10
        while not manifest_file.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(manifest_file.exists())
        delivered = json.loads(manifest_file.read_text())
        self.assertEqual(delivered['length'], len(data))
        self.assertEqual(delivered['chain'], chain_of(data))
        self.assertEqual(delivered['blocks'], blocks_of(data))

        # SIGKILL the controller; its orphaned worker exits on pipe EOF.
        first.send_signal(9)
        first.wait()
        wait_dead(worker_pid)

        # A replacement controller confirms the complete checkpoint without a
        # live worker, then the manifest is readable after source deletion.
        self.ready_gate.unlink()
        second = self.start_controller()
        wait_event(self.events,
                   lambda e: e['event'] == 'ready' and e['label'] == 'killman'
                   and e['pid'] is None)
        wait_event(self.events,
                   lambda e: e['event'] == 'return' and e['label'] == 'killman')
        second.wait(timeout=20)

        source.unlink()
        reopened = JobQueue(self.root)
        self._queues.append(reopened)
        self.assertEqual(reopened.manifest('killman'), delivered)
        self.assertEqual(reopened.status('killman')[0], 'done')


if __name__ == '__main__':
    unittest.main(verbosity=2)
