"""Acceptance and unit tests for replica.Repair (replica.py)."""
import hashlib
import multiprocessing as mp
import os
import signal
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from replica import CHUNK, Replica, block_count

ROOT = Path(__file__).resolve().parent


def block_digest(data):
    return hashlib.sha256(data).hexdigest()


def rolling_chain(blocks):
    chain = bytes(32)
    for part in blocks:
        chain = hashlib.sha256(chain + part).digest()
    return chain.hex()


def build_scenario(root):
    """A,B,C,C prefix, many correct blocks, and a short tail."""
    a = b'A' * CHUNK
    b = b'B' * CHUNK
    c = b'C' * CHUNK
    x = b'X' * CHUNK
    correct_middle = [bytes((0x40 + i) * (j % 251 + 1) & 0xFF for j in range(CHUNK))
                      for i in range(7)]
    tail = b'TAIL-' + bytes(range(40)) + b'!' * 54  # 100 bytes, short tail

    original_blocks = [a, b, c, c] + correct_middle + [tail]
    n = len(original_blocks)
    length = sum(map(len, original_blocks))
    assert block_count(length) == n and len(tail) < CHUNK

    manifest = {
        'length': length,
        'chain': rolling_chain(original_blocks),
        'blocks': [block_digest(part) for part in original_blocks],
    }
    original = b''.join(original_blocks)

    # Corrupted replica: B,A,X,X at the head and a wrong short tail.
    corrupted_blocks = [b, a, x, x] + correct_middle + [b'X' * len(tail)]
    corrupted = b''.join(corrupted_blocks)
    assert len(corrupted) == length

    repdir = Path(root) / 'repdir'
    repdir.mkdir()
    image = repdir / 'mirror.img'
    image.write_bytes(corrupted)

    d_positions = [i for i in range(n)
                   if block_digest(corrupted_blocks[i]) != manifest['blocks'][i]]
    d = len(d_positions)
    assert d_positions == [0, 1, 2, 3, n - 1]
    return {
        'repdir': repdir, 'image': image, 'manifest': manifest,
        'original': original, 'original_blocks': original_blocks,
        'corrupted_blocks': corrupted_blocks, 'n': n, 'd': d,
        'tail_index': n - 1,
    }


def extra_allocated(directory, image):
    """Sum st_blocks*512 of every regular file besides the initial image."""
    image_resolved = Path(image).resolve()
    total = 0
    details = []
    for path in Path(directory).iterdir():
        try:
            if path.is_file() and path.resolve() != image_resolved:
                allocated = path.stat().st_blocks * 512
                total += allocated
                details.append((path.name, allocated))
        except FileNotFoundError:
            pass
    return total, sorted(details)


def space_cap(n, d):
    return 256 * 1024 + 256 * n + 4096 * d


def writer_child(image, manifest, index, data, ready, error_file, linger):
    try:
        replica = Replica(image)
        requested = replica.begin(manifest)
        assert index in requested, requested
        replica.put(index, data)
    except BaseException:  # report any failure back to the parent
        import traceback
        Path(error_file).write_text(traceback.format_exc())
    ready.set()
    linger.wait(60)


def reader_child(image, stop, bad_queue, counter):
    handle = Replica(image)
    expected = b'B' * CHUNK
    while not stop.is_set():
        chunk = handle.read_block(0)
        with counter.get_lock():
            counter.value += 1
        if chunk != expected:
            bad_queue.put(chunk[:16])
            return


class ReplicaAcceptance(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.temp = Path(self._temp.name)

    def tearDown(self):
        self._temp.cleanup()

    def test_full_acceptance_with_sigkill_writer_and_space_budget(self):
        scene = build_scenario(self.temp)
        image = scene['image']
        manifest = scene['manifest']
        n, d = scene['n'], scene['d']
        cap = space_cap(n, d)
        max_extra = 0

        def measure(label):
            nonlocal max_extra
            total, details = extra_allocated(scene['repdir'], image)
            max_extra = max(max_extra, total)
            self.assertLessEqual(total, cap,
                                 '%s: extra=%d cap=%d details=%s'
                                 % (label, total, cap, details))
            return total, details

        replica = Replica(image)
        requested = replica.begin(manifest)
        self.assertEqual(requested, [2, scene['tail_index']])
        measure('after-begin')

        # Wrong block-2 data is rejected; the request stays outstanding.
        with self.assertRaises(ValueError):
            replica.put(2, b'X' * CHUNK)
        self.assertEqual(Replica(image).begin(manifest),
                         [2, scene['tail_index']])
        measure('after-rejected-put')

        # A separate writer process accepts the correct block 2 (which also
        # fills target 3, sharing the C content), then is SIGKILLed after the
        # write call has returned and the bytes are durable.
        ctx = mp.get_context('fork')
        ready = ctx.Event()
        linger = ctx.Event()
        error_file = self.temp / 'writer_error.txt'
        writer = ctx.Process(
            target=writer_child,
            args=(str(image), manifest, 2, b'C' * CHUNK,
                  ready, str(error_file), linger))
        writer.start()
        self.assertTrue(ready.wait(20), 'writer never finished put')
        if error_file.exists():
            self.fail('writer failed:\n%s' % error_file.read_text())
        writer.kill()
        writer.join(10)
        self.assertFalse(writer.is_alive())
        measure('after-sigkill')

        # Reopen: only the short tail remains; readers still see B,A,X,X.
        reopened = Replica(image)
        self.assertEqual(reopened.begin(manifest), [scene['tail_index']])
        self.assertEqual(reopened.read_block(0), b'B' * CHUNK)
        self.assertEqual(reopened.read_block(1), b'A' * CHUNK)
        self.assertEqual(reopened.read_block(2), b'X' * CHUNK)
        self.assertEqual(reopened.read_block(3), b'X' * CHUNK)
        self.assertEqual(reopened.read_block(scene['tail_index']),
                         b'X' * len(scene['original_blocks'][-1]))
        measure('after-reopen')

        # Finish the tail and activate.
        reopened.put(scene['tail_index'], scene['original_blocks'][-1])
        measure('after-tail-put')
        reopened.activate()
        measure('after-activate')

        # Reopen again: every block matches the original content.
        final = Replica(image)
        for i, expected in enumerate(scene['original_blocks']):
            self.assertEqual(final.read_block(i), expected,
                             'block %d mismatch after activation' % i)
        self.assertEqual(image.read_bytes(), scene['original'])
        total, details = measure('final-reopen')
        self.assertLess(max_extra, cap)
        # The initial image is still the same file (committed in place); the
        # session and staging are gone and only the committed marker remains.
        names = {name for name, _ in details}
        self.assertIn('.' + image.name + '.replica.committed', names)
        self.assertFalse(any('.replica.session' in name or '.replica.stage' in name
                             for name in names), names)

    def test_bad_rolling_chain_blocks_commit_and_abort_allows_restart(self):
        scene = build_scenario(self.temp)
        image = scene['image']
        good = scene['manifest']
        # Block digests are all correct; only the overall rolling chain is bad.
        bad_chain = dict(good, chain='f' * 64)
        corrupted_bytes = image.read_bytes()

        replica = Replica(image)
        self.assertEqual(replica.begin(bad_chain), [2, scene['tail_index']])
        # Missing blocks: activate refuses with RuntimeError and changes nothing.
        with self.assertRaises(RuntimeError):
            replica.activate()
        self.assertEqual(image.read_bytes(), corrupted_bytes)
        replica.put(2, b'C' * CHUNK)
        replica.put(scene['tail_index'], scene['original_blocks'][-1])
        with self.assertRaises(ValueError):
            replica.activate()
        # Failed whole-image verification must not move a single reader byte.
        self.assertEqual(image.read_bytes(), corrupted_bytes)
        self.assertEqual(replica.read_block(0), b'B' * CHUNK)
        self.assertEqual(replica.read_block(2), b'X' * CHUNK)

        # The zero-missing variant: a fully block-correct image with a wrong
        # rolling chain fails verification and leaves the image untouched.
        good_image = self.temp / 'good.img'
        good_image.write_bytes(scene['original'])
        plain = Replica(good_image)
        self.assertEqual(plain.begin(bad_chain), [])
        with self.assertRaises(ValueError):
            plain.activate()
        self.assertEqual(good_image.read_bytes(), scene['original'])

        # Abort the failed repair; staging is discarded and the old bytes kept.
        replica.abort()
        self.assertEqual(image.read_bytes(), corrupted_bytes)
        with self.assertRaises(RuntimeError):
            replica.activate()
        with self.assertRaises(RuntimeError):
            replica.abort()

        # Restart with the correct manifest on the same handle and complete.
        self.assertEqual(replica.begin(good), [2, scene['tail_index']])
        replica.put(2, b'C' * CHUNK)
        replica.put(scene['tail_index'], scene['original_blocks'][-1])
        replica.activate()
        self.assertEqual(image.read_bytes(), scene['original'])
        final = Replica(image)
        for i, expected in enumerate(scene['original_blocks']):
            self.assertEqual(final.read_block(i), expected)

    def test_lifecycle_and_validation_errors(self):
        data = b'A' * CHUNK + b'B' * CHUNK + b'C' * CHUNK + b'T' * 10
        blocks = [data[o:o + CHUNK] for o in range(0, len(data), CHUNK)]
        manifest = {
            'length': len(data),
            'chain': rolling_chain(blocks),
            'blocks': [block_digest(p) for p in blocks],
        }
        image = self.temp / 'img.bin'
        image.write_bytes(data)

        # No session yet: mutating calls are RuntimeError.
        r = Replica(image)
        with self.assertRaises(RuntimeError):
            r.put(0, blocks[0])
        with self.assertRaises(RuntimeError):
            r.activate()
        with self.assertRaises(RuntimeError):
            r.abort()

        # read_block bounds and tail length.
        self.assertEqual(r.read_block(0), b'A' * CHUNK)
        self.assertEqual(r.read_block(3), b'T' * 10)
        for bad in (4, -1, '0', True, None):
            with self.assertRaises(ValueError):
                r.read_block(bad)

        # Malformed manifests are ValueError and create no session.
        bad_manifests = [
            None, [], 'nope',
            {'chain': manifest['chain'], 'blocks': manifest['blocks']},
            {'length': len(data), 'blocks': manifest['blocks']},
            {'length': -1, 'chain': manifest['chain'], 'blocks': manifest['blocks']},
            {'length': '12', 'chain': manifest['chain'], 'blocks': manifest['blocks']},
            {'length': len(data) + 1, 'chain': manifest['chain'], 'blocks': manifest['blocks']},
            {'length': len(data), 'chain': 'z' * 64, 'blocks': manifest['blocks']},
            {'length': len(data), 'chain': 'A' * 64, 'blocks': manifest['blocks']},
            {'length': len(data), 'chain': 'ab', 'blocks': manifest['blocks']},
            {'length': len(data), 'chain': manifest['chain'], 'blocks': ['0' * 63]},
            {'length': len(data), 'chain': manifest['chain'], 'blocks': ['F' * 64]},
            {'length': len(data), 'chain': manifest['chain'], 'blocks': manifest['blocks'][:-1]},
        ]
        for bad in bad_manifests:
            with self.assertRaises(ValueError):
                Replica(image).begin(bad)
        self.assertFalse((self.temp / ('.img.bin.replica.session.json')).exists())

        # A fully correct image needs no downloads and activates cleanly.
        self.assertEqual(r.begin(manifest), [])
        r.activate()
        # After activation every entry point (including begin) is RuntimeError.
        with self.assertRaises(RuntimeError):
            r.begin(manifest)
        with self.assertRaises(RuntimeError):
            r.put(0, blocks[0])
        with self.assertRaises(RuntimeError):
            r.activate()
        with self.assertRaises(RuntimeError):
            r.abort()
        # A freshly reopened handle agrees.
        r2 = Replica(image)
        with self.assertRaises(RuntimeError):
            r2.begin(manifest)
        self.assertEqual(r2.read_block(3), b'T' * 10)

    def test_swap_reuse_idempotent_put_and_different_manifest(self):
        a = b'A' * CHUNK
        b = b'B' * CHUNK
        c = b'C' * CHUNK
        tail = b'tail-bytes!!'  # 12 bytes
        original = [a, b, c, tail]
        data = b''.join(original)
        manifest = {
            'length': len(data),
            'chain': rolling_chain(original),
            'blocks': [block_digest(p) for p in original],
        }
        # Head swap plus a wrong full block and wrong tail.
        corrupted = b''.join([b, a, b'X' * CHUNK, b'X' * len(tail)])
        image = self.temp / 'swap.img'
        image.write_bytes(corrupted)

        r = Replica(image)
        self.assertEqual(r.begin(manifest), [2, 3])

        # Different well-formed manifest during the session is rejected.
        other = dict(manifest, chain='0' * 64,
                     blocks=[block_digest(b'Q' * CHUNK)] * 3
                     + [block_digest(b'Q' * len(tail))])
        with self.assertRaises(ValueError):
            r.begin(other)
        # Same manifest still reports the same remaining requests.
        self.assertEqual(r.begin(manifest), [2, 3])

        # Validation failures leave requests intact.
        with self.assertRaises(ValueError):
            r.put(0, a)  # index 0 is reuse-sourced, not requested
        with self.assertRaises(ValueError):
            r.put(2, b'short')
        with self.assertRaises(ValueError):
            r.put(2, b'X' * CHUNK)
        with self.assertRaises(ValueError):
            r.put(99, c)
        self.assertEqual(r.begin(manifest), [2, 3])

        # Correct put is idempotent and fans out only to its own targets.
        r.put(2, c)
        r.put(2, c)
        self.assertEqual(r.begin(manifest), [3])
        r.put(3, tail)
        r.activate()
        self.assertEqual(image.read_bytes(), data)
        self.assertEqual(Replica(image).read_block(0), a)
        self.assertEqual(Replica(image).read_block(1), b)

    def test_concurrent_reads_during_repair_see_old_bytes(self):
        scene = build_scenario(self.temp)
        image = scene['image']
        manifest = scene['manifest']
        r = Replica(image)
        r.begin(manifest)

        ctx = mp.get_context('fork')
        stop = ctx.Event()
        bad = ctx.Queue()
        counter = ctx.Value('Q', 0)
        reader = ctx.Process(target=reader_child,
                              args=(str(image), stop, bad, counter))
        reader.start()
        try:
            # Run the repair (without activating) while another process reads.
            r.put(2, b'C' * CHUNK)
            r.put(scene['tail_index'], scene['original_blocks'][-1])
            for _ in range(200):
                Replica(image).read_block(0)
            self.assertGreater(counter.value, 0)
            self.assertTrue(bad.empty(), 'reader observed a repaired block')
        finally:
            stop.set()
            reader.join(10)
            if reader.is_alive():
                reader.kill()
                reader.join()
        # The repair is still uncommitted: activation now succeeds.
        r.activate()
        self.assertEqual(image.read_bytes(), scene['original'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
