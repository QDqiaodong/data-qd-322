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
_CLONE_META = 'clone.json'
_CLONE_BLOCKS_DIR = 'blocks'
_CLONE_BLOCK_SUFFIX = '.blk'
_CLONE_META_VERSION = 1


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


def _write_stride_entry(handle, slot, block):
    """Write one fixed-4096-stride shard entry at ``slot * CHUNK``.

    The meaningful ``block`` may be the shortened final tail; the remainder
    of its stride is zero-padded so every produced shard has the exact full
    layout the original ``store`` writes and ``restore`` expects.
    """
    handle.seek(slot * CHUNK)
    handle.write(block)
    padding = CHUNK - len(block)
    if padding > 0:
        handle.write(b'\x00' * padding)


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

    # -- thin clone (read/write overlay + approved seal) --------------------

    def _validate_overlay_path(self, overlay):
        """Resolve and validate the dedicated clone workspace directory."""
        if not isinstance(overlay, (str, os.PathLike)):
            raise ValueError('overlay must be an existing local directory path')
        try:
            path = Path(overlay).resolve(strict=False)
        except (OSError, RuntimeError, ValueError) as exc:
            raise ValueError('invalid overlay path: %s' % exc) from exc
        if not path.is_dir():
            raise ValueError('overlay must be an existing dedicated directory')
        for managed in (self.root, *self.volumes):
            # Reject equality or any containment in either direction so the
            # workspace can never live inside (or contain) library/media data.
            if (path == managed or managed in path.parents
                    or path in managed.parents):
                raise ValueError(
                    'overlay must lie outside the library root and media directories')
        return path

    def open_clone(self, base, overlay, *, dirty_limit):
        """Open a thin, overlay-backed clone of registered archive *base*.

        The clone follows the base length and 4096-byte block layout.  Only
        overwritten blocks and a small binding metadata file are kept inside
        the already-existing *overlay* directory; the base media are never
        modified and the whole image is never read up front.  Reopening with
        the same ``(base, overlay, dirty_limit)`` restores the persisted
        overlays; a different binding raises ``ValueError``.
        """
        if not _valid_name(base):
            raise ValueError('base must be a registered archive name')
        overlay_path = self._validate_overlay_path(overlay)
        if isinstance(dirty_limit, bool) or not isinstance(dirty_limit, int):
            raise ValueError('dirty_limit must be a non-boolean integer')

        with self._locked():
            self.index = self._load_index()
            self._check_configuration()
            entry = self.index['archives'].get(base)
            if entry is None:
                raise ValueError('base archive is not registered: %r' % base)
            length = entry['length']
            count = entry['blocks']
            if dirty_limit < 0 or dirty_limit > count:
                raise ValueError(
                    'dirty_limit must be an integer in [0, %d]' % count)

            meta_path = overlay_path / _CLONE_META
            blocks_dir = overlay_path / _CLONE_BLOCKS_DIR
            if meta_path.exists():
                try:
                    meta = json.loads(meta_path.read_text())
                except (OSError, ValueError) as exc:
                    raise ValueError('clone overlay metadata is unreadable') from exc
                if not isinstance(meta, dict) or meta.get('version') != _CLONE_META_VERSION \
                        or meta.get('base') != base \
                        or meta.get('dirty_limit') != dirty_limit \
                        or meta.get('length') != length \
                        or meta.get('blocks') != count:
                    raise ValueError(
                        'overlay is already bound to a different base or dirty_limit')
            else:
                meta = None

            blocks_dir.mkdir(exist_ok=True)
            dirty = {}
            try:
                entries = list(os.scandir(blocks_dir))
            except OSError:
                entries = []
            for item in entries:
                if not item.is_file(follow_symlinks=False):
                    continue
                fname = item.name
                if not fname.endswith(_CLONE_BLOCK_SUFFIX):
                    continue
                stem = fname[:-len(_CLONE_BLOCK_SUFFIX)]
                if not stem.isascii() or not stem.isdigit():
                    continue
                index = int(stem)
                if not 0 <= index < count:
                    continue
                try:
                    size = item.stat().st_size
                except OSError:
                    continue
                if size != _block_length(length, index):
                    continue
                dirty[index] = Path(item.path)

            # Persist the reconciled binding/state so a reopened clone (and
            # any later diagnostic) sees exactly the covered block set.
            payload = {
                'version': _CLONE_META_VERSION,
                'base': base,
                'length': length,
                'blocks': count,
                'dirty_limit': dirty_limit,
                'dirty': sorted(dirty),
            }
            _atomic_write_json(meta_path, payload)

            return Clone(self, base, overlay_path, length, count,
                         dirty_limit, dirty)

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


class _StripeReader:
    """Reuse open base-shard handles for one seal call.

    Handles are opened lazily per volume and closed when the seal finishes;
    this avoids tens of thousands of open/close cycles on a 64 MiB image while
    keeping every read a bounded ``seek`` + short ``read``.
    """

    def __init__(self, clone):
        self._clone = clone
        self._handles = {}

    def read_entry(self, volume_index, slot, entry_length):
        if volume_index not in self._handles:
            path = self._clone._archive._shard_path(
                volume_index, self._clone._base)
            try:
                self._handles[volume_index] = path.open('rb')
            except OSError:
                self._handles[volume_index] = None
        handle = self._handles[volume_index]
        if handle is None:
            return None
        try:
            handle.seek(slot * CHUNK)
            entry = handle.read(entry_length)
        except OSError:
            return None
        if len(entry) != entry_length:
            return None
        return entry

    def close(self):
        for handle in self._handles.values():
            if handle is not None:
                try:
                    handle.close()
                except OSError:
                    pass
        self._handles.clear()


class Clone:
    """Overlay-backed thin clone of one registered :class:`Archive` base.

    Block geometry is inherited from the base manifest (4096-byte strides,
    one shortened final tail).  Covered blocks live as individual files in
    the overlay workspace; uncovered blocks are served one stripe at a time
    from the three media shards and always verified against the trusted base
    manifest before being returned.  ``seal`` streams the assembled logical
    image into a brand-new three-shard archive without ever holding the whole
    image in memory.
    """

    def __init__(self, archive, base, overlay, length, count,
                 dirty_limit, dirty):
        self._archive = archive
        self._base = base
        self._overlay = overlay
        self._length = length
        self._count = count
        self._dirty_limit = dirty_limit
        # index -> overlay block path; only the covered-set is retained in
        # memory, never the block contents (bounded per-call buffers only).
        self._dirty = dict(dirty)
        self._meta_path = overlay / _CLONE_META
        self._blocks_dir = overlay / _CLONE_BLOCKS_DIR
        self._manifest_cache = None

    # -- basic properties ----------------------------------------------------

    @property
    def base(self):
        return self._base

    @property
    def overlay(self):
        return self._overlay

    @property
    def dirty_limit(self):
        return self._dirty_limit

    @property
    def dirty_count(self):
        return len(self._dirty)

    def _block_length(self, index):
        return _block_length(self._length, index)

    @staticmethod
    def _check_index(index, count):
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError('block index must be an integer')
        if index < 0 or index >= count:
            raise ValueError('block index %r is out of range [0, %d)'
                             % (index, count))
        return index

    def _base_manifest(self):
        if self._manifest_cache is None:
            path = self._archive._manifest_path(self._base)
            try:
                manifest = json.loads(path.read_text())
            except (OSError, ValueError) as exc:
                raise RuntimeError(
                    'trusted base manifest for %r is unreadable' % self._base) from exc
            self._archive._validate_manifest(manifest)
            self._manifest_cache = manifest
        return self._manifest_cache

    # -- overlay persistence -------------------------------------------------

    def _persist_meta(self):
        payload = {
            'version': _CLONE_META_VERSION,
            'base': self._base,
            'length': self._length,
            'blocks': self._count,
            'dirty_limit': self._dirty_limit,
            'dirty': sorted(self._dirty),
        }
        _atomic_write_json(self._meta_path, payload)

    def _read_overlay_block(self, index):
        path = self._dirty[index]
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise RuntimeError('overlay block %d is unreadable: %s'
                                % (index, exc)) from exc
        if len(data) != self._block_length(index):
            raise RuntimeError('overlay block %d has the wrong stored length'
                              % index)
        return data

    # -- stripe-scoped base reads --------------------------------------------

    def _read_entry(self, volume_index, slot, entry_length, reader=None):
        """Read one stride entry of a base shard.

        Returns the exact ``entry_length`` meaningful bytes, or ``None`` when
        the volume/shard is inaccessible or the entry is truncated.  Only the
        requested byte range is touched; whole shards are never read.  A
        per-seal :class:`_StripeReader` may reuse open handles for the
        duration of one call; standalone reads open the shard anew so media
        changes between calls are always observed.
        """
        if reader is not None:
            return reader.read_entry(volume_index, slot, entry_length)
        path = self._archive._shard_path(volume_index, self._base)
        try:
            with path.open('rb') as handle:
                handle.seek(slot * CHUNK)
                entry = handle.read(entry_length)
        except OSError:
            return None
        if len(entry) != entry_length:
            return None
        return entry

    def _resolve_base_block(self, index, manifest, reader=None):
        """Return the verified base block *index*, rebuilding within its stripe.

        The direct encoded entry is checked first against the trusted manifest
        digest.  A missing/corrupt direct entry is rebuilt from the other two
        entries of the same stripe (``A = B XOR C`` / ``B = A XOR C``; the
        absent final B is zero).  Only the target block's own stripe is read.
        """
        length = self._length
        count = self._count
        half = (count + 1) // 2
        expected_digest = manifest['blocks'][index]
        expected_len = self._block_length(index)

        if index < half:
            # Target is A_j with j = index.
            j = index
            direct = self._read_entry(0, j, expected_len, reader)
            if direct is not None \
                    and hashlib.sha256(direct).hexdigest() == expected_digest:
                return direct

            a_len = expected_len
            b_exists = half + j < count
            b_len = _block_length(length, half + j) if b_exists else 0
            c_len = max(a_len, b_len)
            c_entry = self._read_entry(2, j, c_len, reader)
            b_entry = self._read_entry(1, j, b_len, reader) if b_exists else b''

            candidates = []
            if c_entry is not None:
                if b_exists and b_entry is not None:
                    rebuilt = _xor_bytes(b_entry, c_entry)[:expected_len]
                    candidates.append(rebuilt)
                elif not b_exists:
                    # C_j = A_j XOR 0 for the B-less final stripe.
                    candidates.append(c_entry[:expected_len])
        else:
            # Target is B_j with j = index - half.
            j = index - half
            direct = self._read_entry(1, j, expected_len, reader)
            if direct is not None \
                    and hashlib.sha256(direct).hexdigest() == expected_digest:
                return direct

            a_len = _block_length(length, j)
            c_len = max(a_len, expected_len)
            a_entry = self._read_entry(0, j, a_len, reader)
            c_entry = self._read_entry(2, j, c_len, reader)

            candidates = []
            if a_entry is not None and c_entry is not None:
                rebuilt = _xor_bytes(a_entry, c_entry)[:expected_len]
                candidates.append(rebuilt)

        for candidate in candidates:
            if len(candidate) == expected_len \
                    and hashlib.sha256(candidate).hexdigest() == expected_digest:
                return candidate

        raise RuntimeError(
            'base block %d cannot be verified from its stripe of %r'
            % (index, self._base))

    def _resolve_logical(self, index, manifest=None, reader=None):
        """Overlay-first logical block resolution (used by reads and seal)."""
        if index in self._dirty:
            return self._read_overlay_block(index)
        if manifest is None:
            manifest = self._base_manifest()
        return self._resolve_base_block(index, manifest, reader)

    # -- public API -----------------------------------------------------------

    def read_block(self, index):
        """Return logical block *index* (exact base block length).

        Overlay covers win; uncovered blocks are verified against the base
        manifest with same-stripe reconstruction when needed.  A block that
        cannot be verified raises ``RuntimeError``; bad indices raise
        ``ValueError``.
        """
        self._check_index(index, self._count)
        with self._archive._locked(shared=True):
            return self._resolve_logical(index)

    def write_block(self, index, data):
        """Overwrite logical block *index* with exact-length ``bytes``.

        Writing an already covered block replaces its payload without growing
        the distinct-block usage; covering a new block beyond ``dirty_limit``
        raises ``RuntimeError`` and leaves all existing covers intact.
        """
        self._check_index(index, self._count)
        if not isinstance(data, bytes):
            raise ValueError('block data must be exactly bytes')
        expected_len = self._block_length(index)
        if len(data) != expected_len:
            raise ValueError(
                'block %d requires exactly %d bytes, got %d'
                % (index, expected_len, len(data)))

        with self._archive._locked():
            if index not in self._dirty and len(self._dirty) >= self._dirty_limit:
                raise RuntimeError(
                    'dirty_limit %d exhausted: no new distinct block may be '
                    'covered' % self._dirty_limit)

            self._blocks_dir.mkdir(exist_ok=True)
            target = self._blocks_dir / ('%d%s' % (index, _CLONE_BLOCK_SUFFIX))
            temporary = target.with_name(target.name + _TMP_SUFFIX)
            try:
                with temporary.open('wb') as out:
                    out.write(data)
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(temporary, target)
                _fsync_dir(self._blocks_dir)
            except OSError as exc:
                try:
                    os.unlink(temporary)
                except OSError:
                    pass
                raise RuntimeError('failed to persist overlay block %d: %s'
                                   % (index, exc)) from exc

            self._dirty[index] = target
            self._persist_meta()

    # -- sealing --------------------------------------------------------------

    def seal(self, name, *, expected_chain):
        """Publish the current logical image as a new three-shard archive.

        *expected_chain* is the approver's independently computed rolling
        digest of the approved target bytes (64 lowercase hex).  The new
        manifest is assembled in logical block order from overlay blocks and
        verifiable base blocks using bounded per-block buffers.  A digest
        mismatch is ``ValueError``; any media/verification/quota failure is
        ``RuntimeError`` and rolls the attempt back completely, leaving the
        overlay covers usable and ``name`` unregistered.
        """
        if not _valid_name(name):
            raise ValueError(
                'archive name must be 1..64 ASCII alphanumeric characters')
        if not _is_hex64(expected_chain):
            raise ValueError(
                'expected_chain must be 64 lowercase hexadecimal characters')

        with self._archive._locked():
            return self._seal_locked(name, expected_chain)

    def _seal_locked(self, name, expected_chain):
        archive = self._archive
        archive.index = archive._load_index()
        archive._check_configuration()
        if name in archive.index['archives']:
            raise ValueError('archive name already stored: %r' % name)

        manifest = self._base_manifest()
        length = self._length
        count = self._count
        half = (count + 1) // 2
        reservation = CHUNK * half

        used = sum(entry['reservation']
                   for entry in archive.index['archives'].values())
        if used + reservation > archive.quota:
            raise RuntimeError('media volume quota exceeded while sealing %r'
                               % name)
        for volume in archive.volumes:
            if not volume.is_dir() or not os.access(volume, os.R_OK | os.W_OK):
                raise RuntimeError('a media volume is unavailable or not writable')

        targets = [archive._shard_path(volume_index, name)
                   for volume_index in range(VOLUME_COUNT)]
        temps = [path.with_name(path.name + _TMP_SUFFIX) for path in targets]

        # Clear leftovers of an interrupted earlier attempt at this name.
        for path in targets + temps:
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass
            except OSError:
                pass

        handles = []
        reader = _StripeReader(self)
        digests = []
        chain = bytes(32)
        try:
            handles = [tmp.open('w+b') for tmp in temps]

            # Pass 1 — logical order: new block digests, rolling chain, and
            # the A (volume 0) / B (volume 1) fixed-stride shard entries.
            for index in range(count):
                block = self._resolve_logical(index, manifest, reader)
                expected_len = _block_length(length, index)
                if not isinstance(block, bytes) or len(block) != expected_len:
                    raise RuntimeError(
                        'logical block %d resolved with an invalid length' % index)
                digests.append(hashlib.sha256(block).hexdigest())
                chain = hashlib.sha256(chain + block).digest()
                if index < half:
                    _write_stride_entry(handles[0], index, block)
                else:
                    _write_stride_entry(handles[1], index - half, block)

            if chain.hex() != expected_chain:
                raise ValueError(
                    'sealed rolling digest %s does not match the approved '
                    'expected_chain %s' % (chain.hex(), expected_chain))

            # Pass 2 — stripe order: C_j = A_j XOR B_j (missing B is zero).
            for j in range(half):
                a_block = self._resolve_logical(j, manifest, reader)
                if half + j < count:
                    b_block = self._resolve_logical(half + j, manifest, reader)
                else:
                    b_block = b''
                c_block = _xor_bytes(a_block, b_block)
                _write_stride_entry(handles[2], j, c_block)

            for handle in handles:
                handle.flush()
                os.fsync(handle.fileno())
            expected_sizes = (half * CHUNK,
                              (count - half) * CHUNK,
                              half * CHUNK)
            for handle, expected_size in zip(handles, expected_sizes):
                if handle.seek(0, os.SEEK_END) != expected_size:
                    raise RuntimeError('sealed shard layout has the wrong size')
        except ValueError:
            self._close_handles(handles)
            reader.close()
            archive._discard_shards(name)
            raise
        except OSError as exc:
            self._close_handles(handles)
            reader.close()
            archive._discard_shards(name)
            raise RuntimeError('failed to write sealed shards: %s' % exc) from exc
        except RuntimeError:
            self._close_handles(handles)
            reader.close()
            archive._discard_shards(name)
            raise
        finally:
            self._close_handles(handles)
            reader.close()

        # Publish the three shards atomically per volume.
        try:
            for volume_index, (tmp, target) in enumerate(zip(temps, targets)):
                os.replace(tmp, target)
                _fsync_dir(archive.volumes[volume_index])
                if target.stat().st_size > reservation:
                    raise RuntimeError('archive shard exceeds its reservation')
        except OSError as exc:
            archive._discard_shards(name)
            raise RuntimeError('failed to publish sealed shards: %s' % exc) from exc
        except RuntimeError:
            archive._discard_shards(name)
            raise

        new_manifest = {
            'length': length,
            'chain': chain.hex(),
            'blocks': digests,
        }
        try:
            _atomic_write_json(archive._manifest_path(name), new_manifest)
            archive.index['archives'][name] = {
                'length': length,
                'blocks': count,
                'reservation': reservation,
            }
            archive._store_index()
            archive._verify_volume_invariants()
        except BaseException:
            archive._discard_shards(name)
            for path in (archive._manifest_path(name),
                         archive._manifest_path(name).with_name(
                             archive._manifest_path(name).name + _TMP_SUFFIX)):
                try:
                    os.unlink(path)
                except OSError:
                    pass
            raise

        return new_manifest

    @staticmethod
    def _close_handles(handles):
        for handle in handles:
            try:
                handle.close()
            except OSError:
                pass
