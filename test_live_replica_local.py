"""Local acceptance / stress tests for replica.LiveReplica.

Mirrors the scripted acceptance in the task statement: the three-block
[A,B,C] image with a short tail and quota 3, the slow/peer/fast exports,
the quota rejection / ack choreography, the SIGKILL-at-observe recovery and
retry, block delivery across updates, the directory space bound and the
64 MiB sparse-update tracemalloc peak.
"""
import multiprocessing as mp
import os
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from replica import CHUNK, MAX_IMAGE_SIZE, HistoryFull, LiveReplica

A = b'A' * CHUNK
B = b'B' * CHUNK
X = b'X' * CHUNK
Q = b'Q' * CHUNK
Z = b'Z' * CHUNK
W = b'W' * CHUNK


def tail(letter):
    return letter + b'-tail-' + bytes(range(40)) + b'!' * 50  # 97 bytes


C = tail(b'C')
Y = tail(b'Y')
assert len(C) == len(Y) < CHUNK

INITIAL = A + B + C


def aux_logical(directory, image):
    """Sum logical (st_size) lengths of every regular file except image."""
    image_resolved = Path(image).resolve()
    total = 0
    details = []
    for root, _dirs, files in os.walk(directory):
        for name in files:
            path = Path(root) / name
            try:
                stat = path.stat()
            except FileNotFoundError:
                continue
            if path.resolve() == image_resolved:
                continue
            total += stat.st_size
            details.append((str(path.relative_to(directory)), stat.st_size))
    return total, sorted(details)


def space_cap(quota):
    return 2 * 1024 * 1024 + 4096 * (quota + 128)


def kill_apply_child(image, quota, expected, changes, ready, measure,
                     measure_file, error_file):
    try:
        replica = LiveReplica(image, quota)

        def observe():
            total, _details = aux_logical(Path(image).parent, image)
            Path(measure_file).write_text(str(total))
            ready.set()
            measure.wait(30)

        replica.apply(expected, changes, observe=observe)
    except BaseException:  # report any failure to the parent
        import traceback
        Path(error_file).write_text(traceback.format_exc())


def ack_child(image, name, index, done_file, error_file):
    try:
        replica = LiveReplica(image, 4)
        replica.ack(name, index)
        Path(done_file).write_text('ok')
    except BaseException:
        import traceback
        Path(error_file).write_text(traceback.format_exc())


class LiveReplicaAcceptance(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.dir = self.temp / 'dedicated'
        self.dir.mkdir()
        self.image = self.dir / 'mirror.img'
        self.image.write_bytes(INITIAL)

    def tearDown(self):
        self._temp.cleanup()

    def check_space(self, quota, label):
        total, details = aux_logical(self.dir, self.image)
        cap = space_cap(quota)
        self.assertLessEqual(total, cap,
                             '%s: aux logical=%d cap=%d details=%s'
                             % (label, total, cap, details))
        return total, details

    def test_scripted_acceptance_flow(self):
        h = 3
        lr = LiveReplica(self.image, h)
        self.assertEqual(lr.revision(), 0)
        self.assertEqual(lr.read_block(0), A)
        self.assertEqual(lr.read_block(1), B)
        self.assertEqual(lr.read_block(2), C)
        self.check_space(h, 'constructed')

        self.assertEqual(lr.open_export('slow'), 0)
        self.assertEqual(lr.open_export('peer'), 0)
        self.check_space(h, 'opens')

        # Update 0 -> 1: [A,B,C] -> [X,B,Y].
        rev = lr.apply(0, {0: X, 2: Y})
        self.assertEqual(rev, 1)
        self.assertEqual(lr.revision(), 1)
        self.assertEqual(self.image.read_bytes(), X + B + Y)
        self.assertEqual(lr.read_block(0), X)
        self.assertEqual(lr.read_block(2), Y)
        self.check_space(h, 'after-update-1')

        # fast pins version 1, i.e. [X,B,Y].
        self.assertEqual(lr.open_export('fast'), 1)

        # Update 1 -> 2: X -> Q.
        self.assertEqual(lr.apply(1, {0: Q}), 2)
        self.assertEqual(self.image.read_bytes(), Q + B + Y)
        self.check_space(h, 'after-x-to-q')

        # The [Z,W,Y] update needs four dedup pairs under quota 3: rejected.
        zw_y = {0: Z, 1: W}
        with self.assertRaises(HistoryFull) as ctx:
            lr.apply(2, zw_y)
        self.assertIsInstance(ctx.exception, RuntimeError)
        # Nothing changed: still revision 2 / [Q,B,Y], cursors intact.
        self.assertEqual(lr.revision(), 2)
        self.assertEqual(self.image.read_bytes(), Q + B + Y)
        self.assertEqual(lr.next_block('slow'), (0, A))
        self.assertEqual(lr.next_block('peer'), (0, A))
        self.assertEqual(lr.next_block('fast'), (0, X))
        self.check_space(h, 'after-rejected-update')

        # Only slow acknowledges A: occupancy is still four pairs.
        lr.ack('slow', 0)
        self.assertEqual(lr.next_block('slow'), (1, B))
        with self.assertRaises(HistoryFull):
            lr.apply(2, zw_y)
        self.assertEqual(lr.revision(), 2)
        self.assertEqual(self.image.read_bytes(), Q + B + Y)

        # peer also acknowledges A: three pairs fit and the update commits.
        lr.ack('peer', 0)
        self.assertEqual(lr.next_block('peer'), (1, B))
        self.assertEqual(lr.apply(2, zw_y), 3)
        self.assertEqual(lr.revision(), 3)
        self.assertEqual(self.image.read_bytes(), Z + W + Y)
        self.check_space(h, 'after-zw y')

        # slow / peer continue their version-0 snapshot: B then the short C.
        self.assertEqual(lr.next_block('slow'), (1, B))
        lr.ack('slow', 1)
        self.assertEqual(lr.next_block('slow'), (2, C))
        lr.ack('slow', 2)
        self.assertIsNone(lr.next_block('slow'))
        # Re-acknowledging an old block is a durable no-op.
        lr.ack('slow', 0)
        lr.ack('slow', 2)
        self.assertIsNone(lr.next_block('slow'))

        self.assertEqual(lr.next_block('peer'), (1, B))
        lr.ack('peer', 1)
        self.assertEqual(lr.next_block('peer'), (2, C))
        lr.ack('peer', 2)
        self.assertIsNone(lr.next_block('peer'))

        # fast delivers its pinned version-1 image [X,B,Y].
        self.assertEqual(lr.next_block('fast'), (0, X))
        lr.ack('fast', 0)
        self.assertEqual(lr.next_block('fast'), (1, B))
        lr.ack('fast', 1)
        self.assertEqual(lr.next_block('fast'), (2, Y))
        lr.ack('fast', 2)
        self.assertIsNone(lr.next_block('fast'))

        # A brand-new export pins revision 3 and delivers [Z,W,Y].
        self.assertEqual(lr.open_export('newbie'), 3)
        self.assertEqual(lr.next_block('newbie'), (0, Z))
        lr.ack('newbie', 0)
        self.assertEqual(lr.next_block('newbie'), (1, W))
        lr.ack('newbie', 1)
        self.assertEqual(lr.next_block('newbie'), (2, Y))
        lr.ack('newbie', 2)
        self.assertIsNone(lr.next_block('newbie'))
        self.check_space(h, 'final')

        # Reopen: version, quota and every export's pin/cursor survive.
        reopened = LiveReplica(self.image, h)
        self.assertEqual(reopened.revision(), 3)
        self.assertEqual(reopened.open_export('slow'), 0)
        self.assertEqual(reopened.open_export('peer'), 0)
        self.assertEqual(reopened.open_export('fast'), 1)
        self.assertEqual(reopened.open_export('newbie'), 3)
        self.assertIsNone(reopened.next_block('slow'))
        self.assertIsNone(reopened.next_block('fast'))
        self.assertIsNone(reopened.next_block('newbie'))
        # A fresh export after reopen still pins and delivers revision 3.
        self.assertEqual(reopened.open_export('again'), 3)
        self.assertEqual(reopened.next_block('again'), (0, Z))
        # The current image is the committed [Z,W,Y].
        for i, expected in enumerate((Z, W, Y)):
            self.assertEqual(reopened.read_block(i), expected)
        total, details = aux_logical(self.dir, self.image)
        self.assertLessEqual(total, space_cap(h), details)
        # No transaction or undo leftovers.
        names = {p.name for p in self.dir.iterdir()}
        self.assertFalse(any('.txn.' in n or '.undo.' in n for n in names),
                         sorted(names))

    def test_observe_fires_once_at_mid_write_window(self):
        lr = LiveReplica(self.image, 3)
        lr.open_export('e')
        calls = []

        def observe():
            calls.append(1)
            # At the callback point block 0 (sorted first actual change) is
            # already new while block 1 is still the old B.
            self.assertEqual(lr.read_block(0), Z)
            self.assertEqual(lr.read_block(1), B)

        rev = lr.apply(0, {0: Z, 1: W}, observe=observe)
        self.assertEqual(rev, 1)
        self.assertEqual(len(calls), 1)
        self.assertEqual(lr.read_block(0), Z)
        self.assertEqual(lr.read_block(1), W)

        # A single-block update also observes exactly once after its write.
        calls.clear()
        lr.apply(1, {1: Q}, observe=lambda: calls.append(1))
        self.assertEqual(len(calls), 1)

    def test_sigkill_at_observe_rolls_back_and_retry_succeeds(self):
        kill_dir = self.temp / 'killdir'
        kill_dir.mkdir()
        image = kill_dir / 'kill.img'
        image.write_bytes(INITIAL)
        h = 3
        parent = LiveReplica(image, h)
        self.assertEqual(parent.open_export('k1'), 0)
        self.assertEqual(parent.open_export('k2'), 0)
        old_bytes = image.read_bytes()

        ctx = mp.get_context('fork')
        ready = ctx.Event()
        gate = ctx.Event()
        measure_file = self.temp / 'measure.txt'
        error_file = self.temp / 'kill_error.txt'
        changes = {0: Z, 2: Y}  # sorted actual write order: block 0 then 2

        child = ctx.Process(
            target=kill_apply_child,
            args=(str(image), h, 0, changes, ready, gate,
                  str(measure_file), str(error_file)))
        child.start()
        self.assertTrue(ready.wait(20), 'observe point never reached')
        self.assertTrue(measure_file.exists(), 'measure was not written')

        # Deterministic mid-window physical state visible without any reopen.
        self.assertEqual(parent.read_block(0), Z)
        self.assertEqual(parent.read_block(2), C)
        measured = int(measure_file.read_text())
        self.assertLessEqual(measured, space_cap(h),
                             'mid-apply aux logical=%d' % measured)

        child.kill()
        child.join(10)
        self.assertFalse(child.is_alive())
        # Do not signal the gate: the SIGKILLed waiter is gone and, as in
        # test_replica's linger pattern, the event is left abandoned.
        if error_file.exists():
            self.fail('kill child reported error:\n'
                      + error_file.read_text())

        # Reopen runs rollback recovery: old version and old image, no mix.
        reopened = LiveReplica(image, h)
        self.assertEqual(reopened.revision(), 0)
        self.assertEqual(image.read_bytes(), old_bytes)
        self.assertEqual(reopened.read_block(0), A)
        self.assertEqual(reopened.read_block(1), B)
        self.assertEqual(reopened.read_block(2), C)
        total, details = aux_logical(kill_dir, image)
        self.assertLessEqual(total, space_cap(h), details)
        names = {p.name for p in kill_dir.iterdir()}
        self.assertFalse(any('.txn.' in n or '.undo.' in n for n in names),
                         sorted(names))
        # Export pins and cursors survived and still serve the v0 snapshot.
        self.assertEqual(reopened.next_block('k1'), (0, A))
        self.assertEqual(reopened.next_block('k2'), (0, A))

        # The spec's retry path: re-issue the same update on the reopened
        # handle and let it complete.
        self.assertEqual(reopened.apply(0, changes), 1)
        self.assertEqual(reopened.revision(), 1)
        self.assertEqual(image.read_bytes(), Z + B + Y)
        self.assertEqual(reopened.read_block(0), Z)
        self.assertEqual(reopened.read_block(2), Y)
        total, details = aux_logical(kill_dir, image)
        self.assertLessEqual(total, space_cap(h), details)

    def test_cross_process_ack_is_durable(self):
        xdir = self.temp / 'xproc'
        xdir.mkdir()
        image = xdir / 'x.img'
        image.write_bytes(A + B)
        lr = LiveReplica(image, 4)
        self.assertEqual(lr.open_export('worker'), 0)
        done = self.temp / 'ack_done.txt'
        error = self.temp / 'ack_error.txt'
        ctx = mp.get_context('fork')
        child = ctx.Process(target=ack_child,
                            args=(str(image), 'worker', 0, str(done),
                                  str(error)))
        child.start()
        child.join(20)
        self.assertFalse(child.is_alive(), 'ack child hung')
        if error.exists():
            self.fail('ack child failed:\n' + error.read_text())
        self.assertTrue(done.exists())

        reopened = LiveReplica(image, 4)
        # The child's ack of block 0 is persisted: delivery resumes at 1.
        self.assertEqual(reopened.next_block('worker'), (1, B))
        reopened.ack('worker', 1)
        self.assertIsNone(reopened.next_block('worker'))

    def test_quota_zero_and_boundary_quota_values(self):
        qdir = self.temp / 'quota0'
        qdir.mkdir()
        image = qdir / 'q.img'
        image.write_bytes(A + B)

        lr = LiveReplica(image, 0)
        lr.open_export('e')
        # Any differing unacked block exceeds a zero quota.
        with self.assertRaises(HistoryFull):
            lr.apply(0, {0: X})
        self.assertEqual(lr.revision(), 0)
        self.assertEqual(image.read_bytes(), A + B)
        # Deliver and acknowledge block 0; block 1 equals the untouched tail
        # of the update, so the same change is now admitted.
        self.assertEqual(lr.next_block('e'), (0, A))
        lr.ack('e', 0)
        self.assertEqual(lr.apply(0, {0: X}), 1)
        self.assertEqual(image.read_bytes(), X + B)

        # Accepted quota endpoints on fresh images.
        for endpoint in (0, 1024):
            endpoint_image = qdir / ('ep%d.img' % endpoint)
            endpoint_image.write_bytes(A)
            LiveReplica(endpoint_image, endpoint)
        # Invalid constructor arguments are rejected before any state use.
        for bad in (-1, 1025, 1.0, True, False, '3', None):
            with self.assertRaises(ValueError):
                LiveReplica(self.image, bad)

        # Reopening with a different quota is rejected, never silently changed.
        with self.assertRaises(ValueError):
            LiveReplica(image, 2)

    def test_validation_errors(self):
        lr = LiveReplica(self.image, 3)

        bad_names = ['', 'a' * 65, 'bad-name', 'bad name', 'éclair',
                     'a.b', 'a/b', 1, None, b'slow']
        for name in bad_names:
            with self.assertRaises(ValueError):
                lr.open_export(name)
            with self.assertRaises(ValueError):
                lr.next_block(name)
            with self.assertRaises(ValueError):
                lr.ack(name, 0)

        lr.open_export('slow')
        lr.open_export('peer')
        lr.open_export('fast')

        # Unknown export (well-formed name).
        with self.assertRaises(ValueError):
            lr.next_block('ghost')
        with self.assertRaises(ValueError):
            lr.ack('ghost', 0)

        # Skip-ahead and bad indices.
        with self.assertRaises(ValueError):
            lr.ack('slow', 1)
        with self.assertRaises(ValueError):
            lr.ack('slow', -1)
        with self.assertRaises(ValueError):
            lr.ack('slow', '0')
        with self.assertRaises(ValueError):
            lr.ack('slow', True)
        # Ack at/after end on a fresh export with the three-block image.
        lr.ack('slow', 0)
        lr.ack('slow', 1)
        lr.ack('slow', 2)
        self.assertIsNone(lr.next_block('slow'))
        with self.assertRaises(ValueError):
            lr.ack('slow', 3)

        # read_block validation.
        for bad in (3, -1, '0', True, None):
            with self.assertRaises(ValueError):
                lr.read_block(bad)

        # apply argument validation.
        with self.assertRaises(ValueError):
            lr.apply('0', {0: X})
        with self.assertRaises(ValueError):
            lr.apply(0, [])
        with self.assertRaises(ValueError):
            lr.apply(0, {})
        with self.assertRaises(ValueError):
            lr.apply(0, {i: X for i in range(65)})
        with self.assertRaises(ValueError):
            lr.apply(0, {99: X})
        with self.assertRaises(ValueError):
            lr.apply(0, {0: b'short'})
        with self.assertRaises(ValueError):
            lr.apply(0, {2: b'X' * CHUNK})  # tail block needs 97 bytes
        with self.assertRaises(ValueError):
            lr.apply(0, {0: 'not-bytes'})
        with self.assertRaises(ValueError):
            lr.apply(0, {True: X})
        with self.assertRaises(ValueError):
            lr.apply(0, {0: X}, observe=123)

        # Stale version.
        with self.assertRaises(ValueError):
            lr.apply(5, {0: X})

        # No actual change (all supplied bytes equal current content).
        with self.assertRaises(ValueError):
            lr.apply(0, {0: A, 1: B, 2: C})
        self.assertEqual(lr.revision(), 0)

        # Exactly 64 distinct names are allowed; the 65th is rejected.
        for i in range(64 - 3):
            lr.open_export('n%02d' % i)
        with self.assertRaises(ValueError):
            lr.open_export('one-too-many')

    def test_reopen_keeps_cursor_and_pinned_bytes(self):
        lr = LiveReplica(self.image, 3)
        lr.open_export('slow')
        lr.apply(0, {0: X, 2: Y})
        lr.ack('slow', 0)  # cursor now 1; pinned snapshot stays v0
        lr2 = LiveReplica(self.image, 3)
        self.assertEqual(lr2.open_export('slow'), 0)
        self.assertEqual(lr2.next_block('slow'), (1, B))
        lr2.ack('slow', 1)
        lr3 = LiveReplica(self.image, 3)
        self.assertEqual(lr3.next_block('slow'), (2, C))

    def test_64mib_sparse_update_space_and_tracemalloc_peak(self):
        big = self.temp / 'big64.img'
        block_count = MAX_IMAGE_SIZE // CHUNK  # 16384 full blocks
        with open(big, 'wb') as handle:
            handle.truncate(MAX_IMAGE_SIZE)  # sparse logical 64 MiB image

        quota = 1024
        tracemalloc.start(25)
        try:
            lr = LiveReplica(big, quota)
            _current, peak_ctor = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertLessEqual(peak_ctor, 16 * 1024 * 1024,
                             'ctor peak %d' % peak_ctor)

        lr.open_export('big')
        new_first = b'P' * CHUNK
        new_last = b'Q' * CHUNK
        tracemalloc.start(25)
        try:
            revision = lr.apply(0, {0: new_first, block_count - 1: new_last})
            _current, peak_apply = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(revision, 1)
        self.assertLessEqual(peak_apply, 16 * 1024 * 1024,
                             'apply peak %d' % peak_apply)
        self.assertEqual(lr.read_block(0), new_first)
        self.assertEqual(lr.read_block(block_count - 1), new_last)
        self.assertEqual(lr.read_block(1), b'\x00' * CHUNK)

        tracemalloc.start(25)
        try:
            reopened = LiveReplica(big, quota)
            _current, peak_reopen = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertLessEqual(peak_reopen, 16 * 1024 * 1024,
                             'reopen peak %d' % peak_reopen)
        self.assertEqual(reopened.revision(), 1)
        self.assertEqual(reopened.read_block(0), new_first)

        total, details = aux_logical(big.parent, big)
        self.assertLessEqual(total, space_cap(quota), details)
        # The sparse image itself stays thinly allocated.
        image_blocks = big.stat().st_blocks
        self.assertLess(image_blocks * 512, 8 * 1024 * 1024)


if __name__ == '__main__':
    unittest.main(verbosity=2)
