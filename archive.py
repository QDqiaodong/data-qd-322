"""Single-media-failure tolerant backup archive on three capped volumes.

The archive stores content exclusively on three dedicated media directories
(configured in a fixed order); the library root holds trusted metadata only.
Calls are serial and a media directory may be offline between calls; the
library reopens with the same configuration while a volume is missing.

2-of-3 XOR coding
-----------------
An archive has N sequential 4 KiB blocks (the final block may be short).  With
``h = ceil(N / 2)`` the blocks are split into a first half ``A_0..A_{h-1}`` and
a second half ``B_0..B_{m-1}`` (``m = N - h``; a missing B is treated as zero
bytes).  The three volumes hold:

* volume 0: the A blocks;
* volume 1: the B blocks;
* volume 2: ``C_j = A_j XOR B_j`` at the longer of the two lengths.

Any two shards rebuild every block: A+B directly, ``B = A XOR C`` or
``A = B XOR C`` (results are trimmed to the manifest block length).  Each shard
is at most ``h * 4096`` bytes, which is exactly the per-volume reservation
``4096 * ceil(N/2)``.  Rebuilt bytes are never trusted blindly: every delivered
block is checked against its manifest SHA-256 and the whole file against the
rolling ``sha256(chain + block)`` digest before the destination is replaced.
"""
import fcntl
import hashlib
import json
import os
import stat
from contextlib import contextmanager
from pathlib import Path

CHUNK = 4096
MAX_INPUT = 64 * 1024 * 1024
MAX_NAME = 64
VOLUME_COUNT = 3
_HEX64 = frozenset('0123456789abcdef')
_INDEX = 'index.json'
_LOCK = 'archive.lock'
_MANIFEST_DIR = 'manifests'
_SHARD_SUFFIX = '.bin'
_TMP_SUFFIX = '.tmp'


def _valid_name(name):
    return (isinstance(name, str) and 0 < len(name) <= MAX_NAME
            and name.isascii() and name.isalnum())


def _is_hex64(value):
    return (isinstance(value, str) and len(value) == 64
            and all(ch in _HEX64 for ch in value))


def _block_count(length):
    return (length + CHUNK - 1) // CHUNK


def _block_length(length, index):
    return min(CHUNK, length - index * CHUNK)


def _xor_bytes(left, right):
    """XOR two byte strings, zero-padding the shorter one."""
    size = max(len(left), len(right))
    value = (int.from_bytes(left.ljust(size, b'\0'), 'big')
             ^ int.from_bytes(right.ljust(size, b'\0'), 'big'))
    return value.to_bytes(size, 'big')


def _atomic_write_json(path, payload):
    temporary = path.with_name(path.name + _TMP_SUFFIX)
    with temporary.open('w') as out:
        json.dump(payload, out)
        out.flush()
        os.fsync(out.fileno())
    os.replace(temporary, path)
    _fsync_dir(path.parent)


def _fsync_dir(directory):
    try:
        fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _directory_file_bytes(directory):
    """Sum of the logical lengths of every regular file below *directory*."""
    total = 0
    for current, _dirs, files in os.walk(directory):
        for fname in files:
            try:
                st = os.stat(os.path.join(current, fname))
            except OSError:
                continue
            if stat.S_ISREG(st.st_mode):
                total += st.st_size
    return total


class Archive:
    """Persistent 2-of-3 backup archive bound to three media directories."""

    def __init__(self, root, volumes, quota):
        self.root = Path(root).resolve()
        if not self.root.is_dir():
            raise ValueError('archive root must be an existing directory')
        if not isinstance(volumes, (list, tuple)) or len(volumes) != VOLUME_COUNT:
            raise ValueError('volumes must be three configured media directories')
        self.volumes = [Path(v).resolve() for v in volumes]
        if len(set(self.volumes)) != VOLUME_COUNT:
            raise ValueError('the three volume directories must be distinct')
        for volume in self.volumes:
            if volume == self.root or self.root in volume.parents:
                raise ValueError('media volumes must be outside the library root')
        for earlier, volume in zip(self.volumes, self.volumes[1:]):
            if earlier in volume.parents or volume in earlier.parents:
                raise ValueError('media volumes must not nest inside each other')
        if isinstance(quota, bool) or not isinstance(quota, int) or quota < 0:
            raise ValueError('quota must be a non-negative integer byte budget')
        self.quota = quota

        self._lock_fd = os.open(str(self.root / _LOCK),
                                os.O_RDWR | os.O_CREAT, 0o600)
        # Take the lock once so a crashed controller cannot leave stale state
        # being swept concurrently; flock is reentrant for this descriptor.
        fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
        try:
            self._manifest_dir = self.root / _MANIFEST_DIR
            self._manifest_dir.mkdir(exist_ok=True)
            self.index = self._load_index()
            if self.index is None:
                self.index = {
                    'version': 1,
                    'quota': self.quota,
                    'volumes': [str(v) for v in self.volumes],
                    'archives': {},
                }
                self._store_index()
            else:
                self._check_configuration()
            # Reclaim leftovers of a store whose process died before the
            # index commit, so media bytes never exceed the reservations.
            self._sweep_stale_writes()
        finally:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)

    def close(self):
        if self._lock_fd is not None:
            os.close(self._lock_fd)
            self._lock_fd = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    # -- locking / metadata -------------------------------------------------

    @contextmanager
    def _locked(self, shared=False):
        flags = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        fcntl.flock(self._lock_fd, flags)
        try:
            yield
        finally:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)

    def _index_path(self):
        return self.root / _INDEX

    def _load_index(self):
        path = self._index_path()
        if not path.exists():
            return None
        return json.loads(path.read_text())

    def _store_index(self):
        _atomic_write_json(self._index_path(), self.index)

    def _check_configuration(self):
        if self.index.get('quota') != self.quota:
            raise ValueError('reopened archive quota differs from the stored configuration')
        stored = [Path(v) for v in self.index.get('volumes', [])]
        if stored != self.volumes:
            raise ValueError('reopened archive volumes differ from the stored configuration')

    def _sweep_stale_writes(self):
        """Remove leftovers of writes interrupted by a killed controller.

        Media directories are dedicated to this archive, so any shard that is
        not backed by a committed index entry (plus every ``.tmp`` staging
        file) belongs to a rolled-back store and counts against no
        reservation.  Uncommitted manifest copies in the library root are
        removed as well.
        """
        committed = set(self.index['archives'])
        for volume in self.volumes:
            if not volume.is_dir():
                continue
            try:
                entries = list(os.scandir(volume))
            except OSError:
                continue
            for entry in entries:
                stale = entry.name.endswith(_TMP_SUFFIX)
                if not stale and entry.name.endswith(_SHARD_SUFFIX):
                    stem = entry.name[:-len(_SHARD_SUFFIX)]
                    stale = stem not in committed
                if stale:
                    try:
                        os.unlink(entry.path)
                    except OSError:
                        pass
        if self._manifest_dir.is_dir():
            try:
                entries = list(os.scandir(self._manifest_dir))
            except OSError:
                entries = []
            for entry in entries:
                stale = entry.name.endswith(_TMP_SUFFIX)
                if not stale and entry.name.endswith('.json'):
                    stale = entry.name[:-len('.json')] not in committed
                if stale:
                    try:
                        os.unlink(entry.path)
                    except OSError:
                        pass

    def _manifest_path(self, name):
        return self._manifest_dir / (name + '.json')

    def _shard_path(self, volume_index, name):
        return self.volumes[volume_index] / (name + _SHARD_SUFFIX)

    # -- validation ----------------------------------------------------------

    @staticmethod
    def _validate_manifest(manifest):
        if not isinstance(manifest, dict):
            raise ValueError('manifest must be a mapping')
        if set(manifest) != {'length', 'chain', 'blocks'}:
            raise ValueError('manifest must contain exactly length, chain and blocks')
        length = manifest['length']
        if isinstance(length, bool) or not isinstance(length, int) \
                or length < 0 or length > MAX_INPUT:
            raise ValueError('manifest length must be an int in [0, 64 MiB]')
        if not _is_hex64(manifest['chain']):
            raise ValueError('manifest chain must be 64 lowercase hex characters')
        blocks = manifest['blocks']
        if not isinstance(blocks, list) or not all(_is_hex64(b) for b in blocks):
            raise ValueError('manifest blocks must be a list of SHA-256 hex digests')
        count = _block_count(length)
        if len(blocks) != count:
            raise ValueError('manifest block count does not match its length')
        return length, count

    def _ensure_outside_managed(self, path, role):
        resolved = Path(path).resolve(strict=False)
        managed = [self.root, *self.volumes]
        for base in managed:
            if resolved == base or base in resolved.parents:
                raise ValueError('%s must lie outside the library and media directories' % role)

    def _read_and_verify_source(self, source, length, count, manifest):
        source = Path(source)
        self._ensure_outside_managed(source, 'source')
        if not source.is_file():
            raise ValueError('source must be an existing regular file')
        try:
            data = source.read_bytes()
        except OSError as exc:
            raise ValueError('source file could not be read: %s' % exc)
        if len(data) != length:
            raise ValueError('source length does not match the manifest')
        chain = bytes(32)
        for index in range(count):
            start = index * CHUNK
            block = data[start:start + CHUNK]
            if len(block) != _block_length(length, index):
                raise ValueError('source block length does not match the manifest')
            if hashlib.sha256(block).hexdigest() != manifest['blocks'][index]:
                raise ValueError('source block digest does not match the manifest')
            chain = hashlib.sha256(chain + block).digest()
        if chain.hex() != manifest['chain']:
            raise ValueError('source rolling digest does not match the manifest')
        return data

    # -- shard coding --------------------------------------------------------

    @staticmethod
    def _build_shards(data, count):
        """Return the three XOR-coded shards and h = ceil(N/2).

        Every shard uses fixed 4096-byte strides between entries, so an entry
        always starts at ``j * 4096``; only the final entry may be short.
        """
        half = (count + 1) // 2
        first = bytearray(half * CHUNK)
        second = bytearray((count - half) * CHUNK)
        coded = bytearray(half * CHUNK)
        for j in range(half):
            a_block = data[j * CHUNK:(j + 1) * CHUNK]
            first[j * CHUNK:j * CHUNK + len(a_block)] = a_block
            if half + j < count:
                b_block = data[(half + j) * CHUNK:(half + j + 1) * CHUNK]
                second[j * CHUNK:j * CHUNK + len(b_block)] = b_block
            else:
                b_block = b''
            c_block = _xor_bytes(a_block, b_block)
            coded[j * CHUNK:j * CHUNK + len(c_block)] = c_block
        return bytes(first), bytes(second), bytes(coded), half

    def _expected_shard_sizes(self, count, half):
        first_size = half * CHUNK
        second_size = (count - half) * CHUNK
        coded_size = half * CHUNK
        return first_size, second_size, coded_size

    @staticmethod
    def _shard_entries(shard, entry_lengths):
        """Split a shard back into its fixed-4096-stride entries.

        A full shard is exactly ``len(entry_lengths) * 4096`` bytes (the
        padding bytes of a short final slot are ignored by slicing); a short
        shard (the second-half shard carries no padding) must end exactly on
        its final entry.  Anything else is treated as corruption.
        """
        slots = len(entry_lengths)
        full_size = slots * CHUNK
        entries = []
        for position, entry_length in enumerate(entry_lengths):
            start = position * CHUNK
            if start + entry_length > len(shard):
                raise RuntimeError('shard is shorter than its manifest layout')
            entries.append(shard[start:start + entry_length])
        if slots and len(shard) == full_size:
            return entries
        expected_short = (slots - 1) * CHUNK + entry_lengths[-1] if slots else 0
        if len(shard) != expected_short:
            raise RuntimeError('shard length does not match its manifest layout')
        return entries

    # -- public API ----------------------------------------------------------

    def store(self, name, source, manifest):
        """Persist *source* under *name*, verifying every byte against *manifest*."""
        if not _valid_name(name):
            raise ValueError('archive name must be 1..64 ASCII alphanumeric characters')
        length, count = self._validate_manifest(manifest)

        with self._locked():
            # Re-read inside the lock: another serial caller cannot have raced,
            # but the on-disk index is always the source of truth.
            self.index = self._load_index()
            self._check_configuration()
            if name in self.index['archives']:
                raise ValueError('archive name already stored: %r' % name)

            data = self._read_and_verify_source(source, length, count, manifest)
            shards = self._build_shards(data, count)
            shard_bytes = shards[:3]
            half = shards[3]
            reservation = CHUNK * half
            for shard in shard_bytes:
                if len(shard) > reservation:
                    raise ValueError('archive data exceeds its reservation')

            for volume in self.volumes:
                if not volume.is_dir() or not os.access(volume, os.R_OK | os.W_OK):
                    raise RuntimeError('a media volume is unavailable or not writable')
            used = sum(entry['reservation']
                       for entry in self.index['archives'].values())
            if used + reservation > self.quota:
                raise RuntimeError('media volume quota exceeded')

            self._write_shards(name, shard_bytes, reservation)
            try:
                _atomic_write_json(self._manifest_path(name), manifest)
                self.index['archives'][name] = {
                    'length': length,
                    'blocks': count,
                    'reservation': reservation,
                }
                self._store_index()
                self._verify_volume_invariants()
            except BaseException:
                self._discard_shards(name)
                for path in (self._manifest_path(name),
                             self._manifest_path(name).with_name(
                                 self._manifest_path(name).name + _TMP_SUFFIX)):
                    try:
                        os.unlink(path)
                    except OSError:
                        pass
                raise

    def restore(self, name, destination):
        """Rebuild the original bytes of *name* at *destination*.

        The destination is replaced only after every rebuilt block and the
        overall rolling digest have been verified against the trusted
        manifest.  A failed restore never creates or overwrites the target.
        """
        if not _valid_name(name):
            raise ValueError('unknown archive name: %r' % name)
        self._ensure_outside_managed(destination, 'destination')
        with self._locked(shared=True):
            self.index = self._load_index()
            self._check_configuration()
            if name not in self.index['archives']:
                raise ValueError('unknown archive name: %r' % name)
            try:
                manifest = json.loads(self._manifest_path(name).read_text())
            except (OSError, ValueError) as exc:
                raise RuntimeError('trusted manifest for %r is unreadable' % name) from exc
            length, count = self._validate_manifest(manifest)
            half = (count + 1) // 2
            expected_sizes = self._expected_shard_sizes(count, half)

            present = self._read_available_shards(name, expected_sizes)
            if len(present) < 2:
                raise RuntimeError('fewer than two media volumes are accessible')

            data = self._recover(manifest, length, count, half, present)
            self._install_destination(Path(destination), data)

    # -- store internals -----------------------------------------------------

    def _write_shards(self, name, shard_bytes, reservation):
        try:
            for volume_index, shard in enumerate(shard_bytes):
                volume = self.volumes[volume_index]
                # Remove orphans of an interrupted earlier attempt first.
                target = self._shard_path(volume_index, name)
                temporary = target.with_name(target.name + _TMP_SUFFIX)
                for stale in (target, temporary):
                    try:
                        os.unlink(stale)
                    except FileNotFoundError:
                        pass
                with temporary.open('wb') as out:
                    out.write(shard)
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(temporary, target)
                _fsync_dir(volume)
                if target.stat().st_size > reservation:
                    raise RuntimeError('archive shard exceeds its reservation')
        except OSError as exc:
            self._discard_shards(name)
            raise RuntimeError('failed to write a media volume: %s' % exc) from exc

    def _discard_shards(self, name):
        for volume_index in range(VOLUME_COUNT):
            target = self._shard_path(volume_index, name)
            temporary = target.with_name(target.name + _TMP_SUFFIX)
            for path in (target, temporary):
                try:
                    os.unlink(path)
                except OSError:
                    pass

    def _verify_volume_invariants(self):
        bound = sum(entry['reservation']
                    for entry in self.index['archives'].values())
        for volume in self.volumes:
            if not volume.is_dir():
                raise RuntimeError('media volume vanished during the store: %s' % volume)
            total = _directory_file_bytes(volume)
            if total > bound:
                raise RuntimeError(
                    'media directory holds %d bytes but only %d are reserved'
                    % (total, bound))
            if bound > self.quota:
                raise RuntimeError('volume reservations exceed the quota')

    # -- restore internals ---------------------------------------------------

    def _read_available_shards(self, name, expected_sizes):
        present = {}
        for volume_index in range(VOLUME_COUNT):
            path = self._shard_path(volume_index, name)
            try:
                with path.open('rb') as handle:
                    shard = handle.read()
            except OSError:
                continue
            if len(shard) != expected_sizes[volume_index]:
                # A truncated or grown shard is silent corruption: treat the
                # whole volume as absent for this archive.
                continue
            present[volume_index] = shard
        return present

    def _recover(self, manifest, length, count, half, present):
        pairs = ((0, 1), (0, 2), (1, 2))
        last_error = None
        for left, right in pairs:
            if left not in present or right not in present:
                continue
            try:
                blocks = self._decode_pair(left, right, present, length, count, half)
                self._verify_blocks(blocks, manifest, length, count)
                return b''.join(blocks)
            except RuntimeError as exc:
                last_error = exc
                continue
        raise RuntimeError('the accessible shards cannot rebuild verified bytes'
                           + (': %s' % last_error if last_error else ''))

    def _decode_pair(self, left, right, present, length, count, half):
        blocks = [None] * count
        shard_a = present.get(0)
        shard_b = present.get(1)
        shard_c = present.get(2)

        if shard_a is not None:
            a_lengths = [_block_length(length, j) for j in range(half)]
            for j, block in enumerate(self._shard_entries(shard_a, a_lengths)):
                blocks[j] = block
        if shard_b is not None:
            b_lengths = [_block_length(length, half + j)
                         for j in range(count - half)]
            for j, block in enumerate(self._shard_entries(shard_b, b_lengths)):
                blocks[half + j] = block
        if shard_c is not None:
            c_lengths = [
                max(_block_length(length, j),
                    _block_length(length, half + j) if half + j < count else 0)
                for j in range(half)]
            coded = self._shard_entries(shard_c, c_lengths)
            for j, c_block in enumerate(coded):
                if left == 0 and right == 2:
                    # B is missing: B_j = A_j XOR C_j.
                    if half + j < count:
                        rebuilt = _xor_bytes(blocks[j], c_block)
                        blocks[half + j] = rebuilt[:_block_length(length, half + j)]
                elif left == 1 and right == 2:
                    # A is missing: A_j = B_j XOR C_j (absent B is zero).
                    b_block = blocks[half + j] if half + j < count else b''
                    rebuilt = _xor_bytes(b_block, c_block)
                    blocks[j] = rebuilt[:_block_length(length, j)]
        if any(block is None for block in blocks):
            raise RuntimeError('pair did not cover every block')
        return blocks

    @staticmethod
    def _verify_blocks(blocks, manifest, length, count):
        if len(blocks) != count:
            raise RuntimeError('rebuilt block count does not match the manifest')
        chain = bytes(32)
        for index, block in enumerate(blocks):
            if len(block) != _block_length(length, index):
                raise RuntimeError('rebuilt block has the wrong length')
            if hashlib.sha256(block).hexdigest() != manifest['blocks'][index]:
                raise RuntimeError('rebuilt block failed its manifest digest')
            chain = hashlib.sha256(chain + block).digest()
        if chain.hex() != manifest['chain']:
            raise RuntimeError('rebuilt file failed its rolling digest')

    @staticmethod
    def _install_destination(destination, data):
        parent = destination.parent
        if not parent.is_dir():
            raise RuntimeError('destination parent directory does not exist')
        if destination.exists() and not destination.is_file():
            raise RuntimeError('destination exists and is not a regular file')
        temporary = parent / ('.%s.restore.%d%s'
                              % (destination.name, os.getpid(), _TMP_SUFFIX))
        try:
            with temporary.open('wb') as out:
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            os.replace(temporary, destination)
            _fsync_dir(parent)
        except OSError as exc:
            try:
                os.unlink(temporary)
            except OSError:
                pass
            raise RuntimeError('failed to install restored file: %s' % exc) from exc
