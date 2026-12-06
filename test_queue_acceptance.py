"""End-to-end acceptance tests for the restartable job queue."""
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

from slot import JobQueue, QueueBusy
from worker import CHUNK

ROOT = Path(__file__).resolve().parent
CONTROLLER = ROOT / 'queue_ctl.py'


def rolling_chain(data):
    chain = bytes(32)
    for offset in range(0, len(data), CHUNK):
        chain = hashlib.sha256(chain + data[offset:offset + CHUNK]).digest()
    return chain.hex()


def wait_for(path, timeout=20):
    deadline = time.monotonic() + timeout
    while not path.exists():
        if time.monotonic() > deadline:
            raise AssertionError('timed out waiting for %s' % path)
        time.sleep(0.02)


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
        time.sleep(0.05)


def count_events(path, predicate):
    return sum(1 for event in read_events(path) if predicate(event))


class HandoffAcceptance(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.ctl = self.temp / 'ctl'
        self.ctl.mkdir()
        self.events = self.ctl / 'events'
        self.stop = self.ctl / 'stop'
        self.progress_gate = self.ctl / 'progress_stop'
        self.ready_gate = self.ctl / 'ready_stop'

    def tearDown(self):
        for proc in getattr(self, '_procs', []):
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            proc.stdout.close()
            proc.stderr.close()
        for queue in getattr(self, '_queues', []):
            queue.close()
        self._temp.cleanup()

    def queue(self):
        queue = JobQueue(self.temp)
        self._queues = getattr(self, '_queues', []) + [queue]
        return queue

    def start_controller(self):
        proc = subprocess.Popen(
            [sys.executable, '-I', '-B', str(CONTROLLER), str(self.temp), str(self.ctl)],
            cwd=str(ROOT),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self._procs = getattr(self, '_procs', []) + [proc]
        return proc

    @staticmethod
    def kill(proc):
        proc.send_signal(signal.SIGKILL)
        proc.wait()

    def test_full_handoff_acceptance(self):
        producer_data = bytes((i * 7) & 0xFF for i in range(8195))
        real_chain = rolling_chain(producer_data)
        wrong_chain = 'f' * 64

        producer = self.temp / 'producer'
        stale_src = self.temp / 'stale_src'
        leaf_src = self.temp / 'leaf_src'
        fresh_src = self.temp / 'fresh_src'
        other_src = self.temp / 'other_src'
        producer.write_bytes(producer_data)
        stale_src.write_bytes(b'stale input')
        leaf_src.write_bytes(b'leaf input')
        fresh_src.write_bytes(b'fresh input')
        other_src.write_bytes(b'other input')

        queue = self.queue()
        queue.submit('producer', producer)
        queue.submit('stale', stale_src, after={'producer': wrong_chain})
        queue.submit('leaf', leaf_src, after={'stale': rolling_chain(b'stale input')})
        queue.submit('fresh', fresh_src, after={'producer': real_chain})
        queue.submit('other', other_src)

        # Controller A: park inside the first progress callback (4096 bytes).
        self.progress_gate.touch()
        a = self.start_controller()
        event = wait_event(self.events,
                           lambda e: e['event'] == 'progress' and e['label'] == 'producer')
        self.assertEqual(event['position'], CHUNK)
        worker_pid = event['pid']
        self.assertTrue(proc_alive(worker_pid))

        # Controller B: the live worker keeps the slot occupied.
        b = self.start_controller()
        busy = wait_event(self.events, lambda e: e['event'] == 'busy')
        self.assertEqual(busy['event'], 'busy')
        b.wait()
        with self.assertRaises(QueueBusy):
            self.queue().run_one()

        # Kill A inside the callback; its orphaned worker must release nothing
        # the kernel lock does not already release when A dies.
        self.kill(a)
        wait_dead(worker_pid)

        # Controller C resumes: chunk at 4096 was already durable, so the next
        # reported positions are 8192 then 8195; park at the ready callback.
        self.progress_gate.unlink()
        self.ready_gate.touch()
        c = self.start_controller()
        wait_event(self.events,
                   lambda e: e['event'] == 'progress' and e['position'] == 2 * CHUNK
                   and e['label'] == 'producer')
        ready = wait_event(self.events,
                           lambda e: e['event'] == 'ready' and e['label'] == 'producer')
        self.assertEqual(ready['position'], 8195)
        self.assertIsNotNone(ready['pid'])
        self.assertEqual(count_events(
            self.events,
            lambda e: e['event'] == 'progress' and e['label'] == 'producer'), 2)
        self.kill(c)
        wait_dead(ready['pid'])

        # The source changes after delivery; the delivered result must win.
        producer.write_bytes(b'completely different bytes now')
        self.ready_gate.unlink()
        d = self.start_controller()
        replayed = wait_event(
            self.events,
            lambda e: e['event'] == 'ready' and e['label'] == 'producer'
            and e['pid'] is None and e['position'] == 8195)
        self.assertIsNone(replayed['pid'])
        ret = wait_event(self.events, lambda e: e['event'] == 'return')
        self.assertEqual(ret['label'], 'producer')
        d.wait()

        state, length, chain = self.queue().status('producer')
        self.assertEqual(state, 'done')
        self.assertEqual(length, 8195)
        self.assertEqual(chain, real_chain)

        # Failure propagation: stale expected the wrong chain, leaf depends on
        # stale; both are blocked without ever spawning a worker.
        for label in ('stale', 'leaf'):
            self.assertEqual(self.queue().status(label), ('blocked', None, None))

        # The remaining runnable jobs execute in registration order.
        e = self.start_controller()
        ret = wait_event(self.events, lambda e: e['event'] == 'return'
                         and e['label'] == 'fresh')
        self.assertEqual(ret['label'], 'fresh')
        e.wait()
        f = self.start_controller()
        ret = wait_event(self.events, lambda e: e['event'] == 'return'
                         and e['label'] == 'other')
        self.assertEqual(ret['label'], 'other')
        f.wait()

        status = self.queue().status
        self.assertEqual(status('fresh'),
                         ('done', len(b'fresh input'), rolling_chain(b'fresh input')))
        self.assertEqual(status('other'),
                         ('done', len(b'other input'), rolling_chain(b'other input')))
        self.assertEqual(status('stale'), ('blocked', None, None))
        self.assertEqual(status('leaf'), ('blocked', None, None))
        self.assertIsNone(self.queue().run_one())

    def test_input_changed_is_terminal_and_blocks_downstream(self):
        data = b'x' * (2 * CHUNK + 7)
        victim = self.temp / 'victim'
        child_src = self.temp / 'child_src'
        independent = self.temp / 'independent_src'
        victim.write_bytes(data)
        child_src.write_bytes(b'child')
        independent.write_bytes(b'independent')

        queue = self.queue()
        queue.submit('victim', victim)
        queue.submit('child', child_src,
                     after={'victim': rolling_chain(data)})
        queue.submit('solo', independent)

        # Park after the first chunk, then replace the registered source.
        self.progress_gate.touch()
        a = self.start_controller()
        wait_event(self.events, lambda e: e['event'] == 'progress')
        self.kill(a)
        victim.write_bytes(b'the registered bytes are gone')

        b = self.start_controller()
        ret = wait_event(self.events, lambda e: e['event'] == 'return')
        self.assertEqual(ret['label'], 'victim')
        b.wait()
        self.assertEqual(self.queue().status('victim'),
                         ('input_changed', None, None))

        # The downstream job is blocked; the independent job still runs.
        c = self.start_controller()
        ret = wait_event(self.events, lambda e: e['event'] == 'return'
                         and e['label'] == 'solo')
        self.assertEqual(ret['label'], 'solo')
        c.wait()
        self.assertEqual(self.queue().status('child'),
                         ('blocked', None, None))
        self.assertIsNone(self.queue().run_one())

        # No stale checkpoint survives for the input_changed job.
        self.assertFalse((self.temp / 'jobs' / 'victim.state.json').exists())

    def test_replacement_before_first_run_is_input_changed(self):
        source = self.temp / 'data'
        downstream_src = self.temp / 'down'
        source.write_bytes(b'original contents')
        downstream_src.write_bytes(b'downstream')
        queue = self.queue()
        queue.submit('job', source)
        queue.submit('down', downstream_src,
                     after={'job': rolling_chain(b'original contents')})

        source.write_bytes(b'replaced before anything ran')
        label = queue.run_one()
        self.assertEqual(label, 'job')
        self.assertEqual(queue.status('job'), ('input_changed', None, None))
        self.assertEqual(queue.status('down'), ('blocked', None, None))
        self.assertIsNone(queue.run_one())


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


if __name__ == '__main__':
    unittest.main()
