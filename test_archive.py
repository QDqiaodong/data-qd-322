"""Acceptance tests for Archive: the 12288-byte quota scenario plus fault cases."""
import hashlib
import os
import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from archive import Archive, CHUNK, VOLUME_COUNT, _atomic_write_json
from worker import CHUNK as WORKER_CHUNK


def rolling_chain(data):
    chain = bytes(32)
    for offset in range(0, len(data), WORKER_CHUNK):
        chain = hashlib.sha256(chain + data[offset:offset + WORKER_CHUNK]).digest()
    return chain.hex()


def blocks_of(data):
    return [hashlib.sha256(data[o:o + WORKER_CHUNK]).hexdigest()
            for o in range(0, len(data), WORKER_CHUNK)]


def manifest_of(data):
    return {'length': len(data), 'chain': rolling_chain(data),
            'blocks': blocks_of(data)}


class ArchiveAcceptance(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.temp = Path(self._temp.name)
        self.root = self.temp / 'library'
        self.root.mkdir()
        self.volumes = [self.temp / ('vol%d' % i) for i in range(VOLUME_COUNT)]
        for volume in self.volumes:
            volume.mkdir()
        self.work = self.temp / 'work'
        self.work.mkdir()
        self.quota = 12288

    def tearDown(self):
        self._temp.cleanup()

    def open_archive(self):
        return Archive(self.root, self.volumes, self.quota)

    def shard_paths(self, name):
        return [volume / (name + '.bin') for volume in self.volumes]

    # -- the full acceptance scenario ---------------------------------------

    def test_full_acceptance_flow(self):
        one_block = b'A' * CHUNK
        source_one = self.work / 'one.bin'
        source_one.write_bytes(one_block)
        manifest_one = manifest_of(one_block)

        # Four blocks, the last one a short tail.
        four = (b'0' * CHUNK + b'1' * CHUNK + b'2' * CHUNK + b'tail!')
        source_four = self.work / 'four.bin'
        source_four.write_bytes(four)
        manifest_four = manifest_of(four)
        bad_manifest = dict(manifest_four)
        bad_manifest['chain'] = 'f' * 64  # correct block digests, wrong chain

        with self.open_archive() as archive:
            archive.store('one', source_one, manifest_one)

            # The bad-chain store is rejected and consumes neither name nor space.
            with self.assertRaises(ValueError):
                archive.store('four', source_four, bad_manifest)
            self.assertNotIn('four', archive.index['archives'])
            for path in self.shard_paths('four'):
                self.assertFalse(path.exists())

            # Reopening during the attempt and retrying with the same name works.
            with Archive(self.root, self.volumes, self.quota) as reopened:
                reopened.store('four', source_four, manifest_four)

            # A further non-empty archive must be refused for quota: 4096 +
            # 8192 reservations already exhaust the 12288 budget.
            with self.assertRaises(RuntimeError):
                archive.store('five', source_one, manifest_one)
            self.assertNotIn('five', archive.index['archives'])

            index = archive.index
            self.assertEqual(index['archives']['one']['reservation'], 4096)
            self.assertEqual(index['archives']['four']['reservation'], 8192)

        # Confirm the physical shard lengths on the media: A, B and C all keep
        # their actual (possibly short) bytes and never exceed reservations.
        one_shards = self.shard_paths('one')
        self.assertEqual([p.stat().st_size for p in one_shards],
                         [CHUNK, 0, CHUNK])
        four_shards = self.shard_paths('four')
        # half = 2: fixed 4096-byte strides in every shard; the B shard's
        # short tail occupies the second slot (offset 4096, length 5).
        self.assertEqual([p.stat().st_size for p in four_shards],
                         [2 * CHUNK, 2 * CHUNK, 2 * CHUNK])
        for paths, reservation in ((one_shards, 4096), (four_shards, 8192)):
            for path in paths:
                self.assertLessEqual(path.stat().st_size, reservation)
        for volume in self.volumes:
            total = sum(p.stat().st_size for p in volume.iterdir() if p.is_file())
            self.assertLessEqual(total, self.quota)

        # Original source files are allowed to disappear after intake.
        source_one.unlink()
        source_four.unlink()

        # Reopen, then rotate every single-volume failure mode and confirm the
        # four-block archive (including its short tail) still restores.
        destinations = []
        for victim in range(VOLUME_COUNT):
            moved = self.temp / ('moved-%d' % victim)
            shutil.move(str(self.volumes[victim]), str(moved))
            try:
                with Archive(self.root, self.volumes, self.quota) as archive:
                    dest = self.work / ('restored-missing-%d' % victim)
                    destinations.append(dest)
                    archive.restore('four', dest)
                    self.assertEqual(dest.read_bytes(), four)
            finally:
                shutil.move(str(moved), str(self.volumes[victim]))

        for victim in range(VOLUME_COUNT):
            path = four_shards[victim]
            original = path.read_bytes()
            flipped = bytes([original[0] ^ 0x01]) + original[1:]
            path.write_bytes(flipped)
            try:
                with Archive(self.root, self.volumes, self.quota) as archive:
                    dest = self.work / ('restored-tampered-%d' % victim)
                    archive.restore('four', dest)
                    self.assertEqual(dest.read_bytes(), four)
            finally:
                path.write_bytes(original)

        # Two volumes offline: restore is refused and an existing target keeps
        # its bytes; a never-existing target is never created.
        with Archive(self.root, self.volumes, self.quota) as archive:
            shutil.move(str(self.volumes[1]), str(self.temp / 'off-1'))
            shutil.move(str(self.volumes[2]), str(self.temp / 'off-2'))
            existing = self.work / 'keep-me'
            existing.write_bytes(b'precious')
            absent = self.work / 'never-created'
            try:
                with self.assertRaises(RuntimeError):
                    archive.restore('four', existing)
                with self.assertRaises(RuntimeError):
                    archive.restore('four', absent)
            finally:
                shutil.move(str(self.temp / 'off-1'), str(self.volumes[1]))
                shutil.move(str(self.temp / 'off-2'), str(self.volumes[2]))
            self.assertEqual(existing.read_bytes(), b'precious')
            self.assertFalse(absent.exists())

            # Media back: the same target now receives the original bytes, and
            # the earlier one-block backup still restores.
            archive.restore('four', existing)
            self.assertEqual(existing.read_bytes(), four)
            one_dest = self.work / 'one-restored'
            archive.restore('one', one_dest)
            self.assertEqual(one_dest.read_bytes(), one_block)

    # -- storage validation and accounting -----------------------------------

    def test_empty_file_round_trip(self):
        source = self.work / 'empty'
        source.write_bytes(b'')
        with self.open_archive() as archive:
            archive.store('empty', source, manifest_of(b''))
            self.assertEqual(archive.index['archives']['empty']['reservation'], 0)
            dest = self.work / 'empty-restored'
            archive.restore('empty', dest)
            self.assertEqual(dest.read_bytes(), b'')
            self.assertEqual(dest.stat().st_size, 0)

    def test_odd_block_count_layout(self):
        # N = 3: half = 2, A has blocks 0,1 and B only block 2.
        data = b'X' * CHUNK + b'Y' * CHUNK + b'z'
        source = self.work / 'odd'
        source.write_bytes(data)
        with self.open_archive() as archive:
            archive.store('odd', source, manifest_of(data))
        sizes = [p.stat().st_size for p in self.shard_paths('odd')]
        # Fixed 4096-byte strides: two A slots, one B slot, two C slots.
        self.assertEqual(sizes, [2 * CHUNK, CHUNK, 2 * CHUNK])
        with self.open_archive() as archive:
            for victim in range(VOLUME_COUNT):
                shutil.move(str(self.volumes[victim]),
                            str(self.temp / 'odd-moved'))
                try:
                    dest = self.work / ('odd-out-%d' % victim)
                    archive.restore('odd', dest)
                    self.assertEqual(dest.read_bytes(), data)
                finally:
                    shutil.move(str(self.temp / 'odd-moved'),
                                str(self.volumes[victim]))

    def test_bad_manifests_and_names_raise_value_error(self):
        source = self.work / 'src'
        source.write_bytes(b'hello')
        good = manifest_of(b'hello')
        with self.open_archive() as archive:
            with self.assertRaises(ValueError):
                archive.store('bad name', source, good)
            with self.assertRaises(ValueError):
                archive.store('', source, good)
            with self.assertRaises(ValueError):
                archive.store('x' * 65, source, good)

            wrong_length = dict(good)
            wrong_length['length'] = 6
            with self.assertRaises(ValueError):
                archive.store('a1', source, wrong_length)

            wrong_block = dict(good)
            wrong_block['blocks'] = ['0' * 64]
            with self.assertRaises(ValueError):
                archive.store('a2', source, wrong_block)

            wrong_chain = dict(good)
            wrong_chain['chain'] = 'a' * 64
            with self.assertRaises(ValueError):
                archive.store('a3', source, wrong_chain)

            # Nothing was admitted and no fragments remain.
            self.assertEqual(archive.index['archives'], {})
            for volume in self.volumes:
                self.assertEqual(list(volume.iterdir()), [])

    def test_source_mismatch_raises_value_error_and_leaves_nothing(self):
        source = self.work / 'src'
        source.write_bytes(b'hello')
        other = manifest_of(b'world')
        with self.open_archive() as archive:
            with self.assertRaises(ValueError):
                archive.store('mismatch', source, other)
            self.assertNotIn('mismatch', archive.index['archives'])
            for volume in self.volumes:
                self.assertEqual(list(volume.iterdir()), [])

    def test_stored_name_cannot_be_overwritten(self):
        source = self.work / 'src'
        source.write_bytes(b'hello')
        with self.open_archive() as archive:
            archive.store('keep', source, manifest_of(b'hello'))
            with self.assertRaises(ValueError):
                archive.store('keep', source, manifest_of(b'hello'))

    def test_unwritable_volume_raises_runtime_error_without_fragments(self):
        source = self.work / 'src'
        source.write_bytes(b'hello')
        with self.open_archive() as archive:
            os.chmod(self.volumes[2], 0o500)
            try:
                if not os.access(self.volumes[2], os.W_OK):
                    with self.assertRaises(RuntimeError):
                        archive.store('blocked', source, manifest_of(b'hello'))
                    self.assertNotIn('blocked', archive.index['archives'])
                    for volume in self.volumes:
                        self.assertEqual([p.name for p in volume.iterdir()
                                          if not p.name.endswith('.tmp')], [])
            finally:
                os.chmod(self.volumes[2], 0o700)

    def test_unknown_name_and_reopen_rules(self):
        source = self.work / 'src'
        source.write_bytes(b'hello')
        with self.open_archive() as archive:
            archive.store('known', source, manifest_of(b'hello'))
            with self.assertRaises(ValueError):
                archive.restore('ghost', self.work / 'x')
            with self.assertRaises(ValueError):
                archive.restore('bad!', self.work / 'x')

        with self.assertRaises(ValueError):
            Archive(self.root, self.volumes, self.quota + 1)
        with self.assertRaises(ValueError):
            Archive(self.root, list(reversed(self.volumes)), self.quota)

    def test_tampered_shard_pair_fallback_recovers(self):
        data = b'q' * CHUNK + b'r' * CHUNK + b'w' * 7
        source = self.work / 'src'
        source.write_bytes(data)
        with self.open_archive() as archive:
            archive.store('tam', source, manifest_of(data))
        # Only volume 0 is corrupted.  The pairs involving it fail digest
        # verification and recovery falls through to the clean (v1, v2) pair.
        v0 = self.shard_paths('tam')[0]
        blob = v0.read_bytes()
        v0.write_bytes(bytes([blob[0] ^ 0xFF]) + blob[1:])
        with self.open_archive() as archive:
            dest = self.work / 'out'
            archive.restore('tam', dest)
            self.assertEqual(dest.read_bytes(), data)

    def test_two_corrupt_shards_fails_without_touching_target(self):
        data = b'q' * CHUNK + b'r' * CHUNK + b'w' * 7
        source = self.work / 'src'
        source.write_bytes(data)
        with self.open_archive() as archive:
            archive.store('lost2', source, manifest_of(data))
        for victim in (0, 2):
            path = self.shard_paths('lost2')[victim]
            blob = path.read_bytes()
            path.write_bytes(bytes([blob[3] ^ 0x01]) + blob[1:])
        existing = self.work / 'keep'
        existing.write_bytes(b'original')
        with self.open_archive() as archive:
            with self.assertRaises(RuntimeError):
                archive.restore('lost2', existing)
        self.assertEqual(existing.read_bytes(), b'original')

    def test_all_shards_bad_fails_without_touching_target(self):
        data = b'q' * CHUNK + b'tail'
        source = self.work / 'src'
        source.write_bytes(data)
        with self.open_archive() as archive:
            archive.store('doomed', source, manifest_of(data))
        for path in self.shard_paths('doomed'):
            blob = path.read_bytes()
            path.write_bytes(bytes([blob[0] ^ 0x01]) + blob[1:])
        existing = self.work / 'untouched'
        existing.write_bytes(b'original')
        with self.open_archive() as archive:
            with self.assertRaises(RuntimeError):
                archive.restore('doomed', existing)
        self.assertEqual(existing.read_bytes(), b'original')

    def test_reopen_reclaims_orphans_from_a_killed_store(self):
        source = self.work / 'src'
        source.write_bytes(b'hello')
        with self.open_archive() as archive:
            archive.store('real', source, manifest_of(b'hello'))
        # Simulate a store that died after writing shards and the manifest but
        # before the index commit.
        ghost_data = b'G' * CHUNK
        ghost_source = self.work / 'ghost-src'
        ghost_source.write_bytes(ghost_data)
        with self.open_archive() as archive:
            data = ghost_source.read_bytes()
            shards = archive._build_shards(data, 1)
            archive._write_shards('ghost', shards[:3], shards[3] * CHUNK)
            _atomic_write_json(archive._manifest_path('ghost'),
                               manifest_of(ghost_data))
        for volume in self.volumes:
            self.assertTrue((volume / 'ghost.bin').exists())
        # A fresh controller reopens, sweeps the orphans, keeps the committed
        # archive, and the media byte total stays inside reservations.
        with self.open_archive() as archive:
            self.assertNotIn('ghost', archive.index['archives'])
            self.assertIn('real', archive.index['archives'])
            for volume in self.volumes:
                self.assertFalse((volume / 'ghost.bin').exists())
            dest = self.work / 'real-out'
            archive.restore('real', dest)
            self.assertEqual(dest.read_bytes(), b'hello')
        self.assertFalse((self.root / 'manifests' / 'ghost.json').exists())

    def test_reopen_and_operate_with_volumes_offline(self):
        data = b'P' * CHUNK + b'tail'
        source = self.work / 'src'
        source.write_bytes(data)
        with self.open_archive() as archive:
            archive.store('flex', source, manifest_of(data))
        moved = self.temp / 'gone-0'
        shutil.move(str(self.volumes[0]), str(moved))
        try:
            # The library still opens with the same configuration.
            with self.open_archive() as archive:
                # Two surviving volumes are enough to restore.
                dest = self.work / 'flex-out'
                archive.restore('flex', dest)
                self.assertEqual(dest.read_bytes(), data)
                # But a store needs all three volumes writable.
                other = self.work / 'other'
                other.write_bytes(b'no')
                with self.assertRaises(RuntimeError):
                    archive.store('nope', other, manifest_of(b'no'))
                self.assertNotIn('nope', archive.index['archives'])
        finally:
            shutil.move(str(moved), str(self.volumes[0]))
        with self.open_archive() as archive:
            dest = self.work / 'flex-out-2'
            archive.restore('flex', dest)
            self.assertEqual(dest.read_bytes(), data)

    def test_source_and_destination_must_stay_outside_managed_dirs(self):
        source = self.work / 'src'
        source.write_bytes(b'hello')
        with self.open_archive() as archive:
            archive.store('bounded', source, manifest_of(b'hello'))
            inside_source = self.volumes[0] / 'imposter'
            inside_source.write_bytes(b'x')
            with self.assertRaises(ValueError):
                archive.store('x1', inside_source, manifest_of(b'x'))
            with self.assertRaises(ValueError):
                archive.store('x2', self.root / 'also', manifest_of(b'x'))
            with self.assertRaises(ValueError):
                archive.restore('bounded', self.volumes[1] / 'out')
            with self.assertRaises(ValueError):
                archive.restore('bounded', self.root / 'out')
            self.assertNotIn('x1', archive.index['archives'])
            self.assertNotIn('x2', archive.index['archives'])

    def test_restore_to_missing_path_and_existing_file(self):
        data = b'final' * 1000
        source = self.work / 'src'
        source.write_bytes(data)
        with self.open_archive() as archive:
            archive.store('dest', source, manifest_of(data))
            new_path = self.work / 'nested' / 'result'
            with self.assertRaises(RuntimeError):
                archive.restore('dest', new_path)  # parent does not exist
            existing = self.work / 'old'
            existing.write_bytes(b'stale contents')
            archive.restore('dest', existing)
            self.assertEqual(existing.read_bytes(), data)


if __name__ == '__main__':
    unittest.main(verbosity=2)
