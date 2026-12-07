"""Block-level repair of a replica image with staged, transactional commit.

The image is a fixed-size regular file inside a dedicated directory.  Until
``activate`` succeeds the image path is never modified: every accepted block is
durable in flat staging files and all planning state lives in a small session
file.  ``activate`` first verifies the rolling digest of the assembled result
(original blocks plus staged replacements) and only then writes the corrected
blocks into the image.  A failed verification leaves the image byte-for-byte
untouched, so every reader keeps seeing the pre-repair bytes.

All on-disk state is keyed by the image file name, so several processes may
drive the same repair in batches; an advisory flock serializes the mutating
calls.  ``read_block`` is lock-free and always reads the current image file.
"""
import fcntl
import hashlib
import json
import os
import re
from contextlib import contextmanager
from pathlib import Path

CHUNK = 4096
MAX_IMAGE_SIZE = 64 * 1024 * 1024
_HEX64 = frozenset('0123456789abcdef')


def block_count(length):
    """Number of 4 KiB blocks for *length* bytes (the last one may be short)."""
    return (length + CHUNK - 1) // CHUNK


def block_length(length, index):
    """Actual byte length of block *index* in an image of *length* bytes."""
    return min(CHUNK, length - index * CHUNK)


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


def _is_lower_hex64(value):
    return (isinstance(value, str) and len(value) == 64
            and all(ch in _HEX64 for ch in value))


class Replica:
    """A repair handle for one image file in a dedicated directory."""

    def __init__(self, image):
        self.image = Path(image)
        if not self.image.is_file():
            raise ValueError('image must be an existing regular file: %r' % image)
        self.directory = self.image.parent
        # Every auxiliary file is a flat sibling of the image so that a simple
        # directory walk accounts for all extra allocated space.
        self._base = '.' + self.image.name + '.replica'
        self.lock_path = self.directory / (self._base + '.lock')
        self.session_path = self.directory / (self._base + '.session.json')
        self.committed_path = self.directory / (self._base + '.committed')

    # ------------------------------------------------------------------ locking

    @contextmanager
    def _locked(self):
        fd = os.open(str(self.lock_path), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(fd)

    def _fsync_directory(self):
        try:
            fd = os.open(str(self.directory), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _atomic_json(self, path, payload):
        temporary = path.with_name(path.name + '.tmp')
        with temporary.open('w') as out:
            json.dump(payload, out)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
        self._fsync_directory()

    # ------------------------------------------------------------- block access

    def _stage_path(self, index):
        return self.directory / ('%s.stage.%d' % (self._base, index))

    def _stage_tmp_path(self, index):
        return self.directory / ('%s.stage.%d.tmp' % (self._base, index))

    def _read_image_block(self, index, size=None):
        if size is None:
            size = self.image.stat().st_size
        count = block_count(size)
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError('block index must be an integer: %r' % (index,))
        if index < 0 or index >= count:
            raise ValueError('block index %d is out of range (0..%d)'
                             % (index, count - 1))
        length = block_length(size, index)
        with self.image.open('rb') as stream:
            stream.seek(index * CHUNK)
            data = stream.read(length)
        if len(data) != length:
            raise ValueError('short read while accessing image block %d' % index)
        return data

    def read_block(self, index):
        """Return the current bytes of block *index* from the image file.

        The tail block is returned with its actual (possibly shorter) length.
        Reads never consult staging and therefore always observe the image as
        it currently is on disk.  Out-of-range indices raise ``ValueError``.
        """
        return self._read_image_block(index)

    # -------------------------------------------------------------- validation

    @staticmethod
    def _validate_manifest(manifest, image_size):
        if not isinstance(manifest, dict):
            raise ValueError('manifest must be a JSON object')
        length = manifest.get('length')
        chain = manifest.get('chain')
        blocks = manifest.get('blocks')
        if isinstance(length, bool) or not isinstance(length, int) or length < 0:
            raise ValueError('manifest.length must be a non-negative integer')
        if length > MAX_IMAGE_SIZE:
            raise ValueError('manifest length exceeds the 64 MiB limit')
        if length != image_size:
            raise ValueError('manifest length %d does not match image size %d'
                             % (length, image_size))
        if not _is_lower_hex64(chain):
            raise ValueError('manifest.chain must be exactly 64 lowercase hex chars')
        if not isinstance(blocks, list):
            raise ValueError('manifest.blocks must be a list of SHA-256 hex strings')
        count = block_count(length)
        if len(blocks) != count:
            raise ValueError('manifest declares %d blocks but length %d needs %d'
                             % (len(blocks), length, count))
        for pos, digest in enumerate(blocks):
            if not _is_lower_hex64(digest):
                raise ValueError('manifest.blocks[%d] is not 64 lowercase hex chars'
                                 % pos)
        return count

    # ------------------------------------------------------------------- plan

    def _scan_image_hashes(self, count, length):
        return [sha256_hex(self._read_image_block(i, length))
                for i in range(count)]

    def _plan(self, manifest):
        """Derive the repair plan from the untouched pre-repair image."""
        length = manifest['length']
        count = block_count(length)
        current = self._scan_image_hashes(count, length)
        expected = manifest['blocks']

        mismatch = [i for i in range(count) if current[i] != expected[i]]
        groups = {}
        for i in mismatch:
            groups.setdefault(expected[i], []).append(i)

        # First image position holding each (block length, digest) pair, so the
        # reuse lookup is O(1) per distinct needed content.
        first_source = {}
        for j in range(count):
            key = (block_length(length, j), current[j])
            if key not in first_source:
                first_source[key] = j

        requests = []
        reuse = {}
        for digest, targets in groups.items():
            representative = min(targets)
            # Any same-length, same-digest block already in the pre-repair
            # image may supply the content -- even if that source position is
            # itself one of the positions waiting for repair (A/B swap).
            source = first_source.get(
                (block_length(length, representative), digest))
            if source is None:
                requests.append(representative)
            else:
                for target in targets:
                    reuse[target] = source
        requests.sort()
        return {
            'count': count,
            'current': current,
            'mismatch': mismatch,
            'groups': groups,
            'requests': requests,
            'reuse': reuse,
        }

    def _stage_matches(self, index, digest, length):
        path = self._stage_path(index)
        try:
            data = path.read_bytes()
        except OSError:
            return False
        return (len(data) == block_length(length, index)
                and sha256_hex(data) == digest)

    def _write_stage(self, index, data):
        temporary = self._stage_tmp_path(index)
        with temporary.open('wb') as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, self._stage_path(index))

    def _cleanup_staging(self):
        for path in self.directory.glob(self._base + '.stage.*'):
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        self._fsync_directory()

    def _session_payload(self, manifest, plan):
        # JSON keys are strings, so the integer reuse map is stringified here.
        return {
            'manifest': manifest,
            'plan': {
                'requests': list(plan['requests']),
                'groups': {digest: list(targets)
                           for digest, targets in plan['groups'].items()},
                'reuse': {str(target): source
                          for target, source in plan['reuse'].items()},
                'mismatch': list(plan['mismatch']),
            },
        }

    def _store_session(self, manifest, plan):
        self._atomic_json(self.session_path, self._session_payload(manifest, plan))

    def _plan_from_session(self, stored):
        """Rebuild a plan-shaped dict from a persisted session payload."""
        if not isinstance(stored, dict):
            return None
        try:
            return {
                'requests': [int(i) for i in stored['requests']],
                'groups': {str(digest): [int(i) for i in targets]
                           for digest, targets in stored['groups'].items()},
                'reuse': {int(t): int(s) for t, s in stored['reuse'].items()},
                'mismatch': [int(i) for i in stored['mismatch']],
            }
        except (KeyError, TypeError, ValueError):
            return None

    def _load_active_state(self):
        if self.committed_path.exists():
            # Activation is durably recorded; sweep any artifacts left by a
            # process that died in the narrow cleanup window.
            self._cleanup_staging()
            try:
                self.session_path.unlink()
            except FileNotFoundError:
                pass
            self._fsync_directory()
            raise RuntimeError('repair has already been activated')
        if not self.session_path.exists():
            raise RuntimeError('no active repair task')
        try:
            state = json.loads(self.session_path.read_text())
            manifest = state['manifest']
        except (OSError, ValueError, KeyError, TypeError):
            raise RuntimeError('repair session state is unreadable')
        if not isinstance(manifest, dict):
            raise RuntimeError('repair session state is corrupt')
        return state

    def _load_active_manifest(self):
        return self._load_active_state()['manifest']

    # --------------------------------------------------------------- public API

    def begin(self, manifest):
        """Validate *manifest* and return the ascending block numbers to fetch.

        Blocks whose content already exists anywhere in the pre-repair image
        are reused locally.  Distinct missing contents are requested once, at
        their smallest target block number.  A repeated ``begin`` with the same
        manifest returns only the requests not yet durably staged; a different
        manifest while a session is active raises ``ValueError``.
        """
        image_size = self.image.stat().st_size
        self._validate_manifest(manifest, image_size)
        with self._locked():
            if self.committed_path.exists():
                self._cleanup_staging()
                try:
                    self.session_path.unlink()
                except FileNotFoundError:
                    pass
                self._fsync_directory()
                raise RuntimeError('repair has already been activated')
            if self.session_path.exists():
                try:
                    previous = json.loads(self.session_path.read_text())
                    same = previous.get('manifest') == manifest
                except (OSError, ValueError):
                    same = False
                if not same:
                    raise ValueError('a different manifest is already active')

            # The image is never modified while a session is active, so the
            # plan is stable; persist it for batch put() calls in other
            # processes that never ran begin in their own process.
            plan = self._plan(manifest)
            self._store_session(manifest, plan)

            length = manifest['length']
            remaining = []
            for representative in plan['requests']:
                digest = manifest['blocks'][representative]
                targets = plan['groups'][digest]
                if all(self._stage_matches(t, digest, length) for t in targets):
                    continue
                remaining.append(representative)
            return remaining

    def put(self, index, data):
        """Accept verified bytes for one requested representative block.

        On success the same content is staged for every target position that
        needs it.  Invalid index/length/digest raises ``ValueError`` and leaves
        all outstanding requests unchanged.  Submitting identical data again is
        a durable no-op.  A missing session raises ``RuntimeError``.
        """
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError('block index must be an integer')
        if not isinstance(data, (bytes, bytearray)):
            raise ValueError('data must be bytes')
        data = bytes(data)

        with self._locked():
            state = self._load_active_state()
            manifest = state['manifest']
            length = manifest['length']
            count = block_count(length)
            if index < 0 or index >= count:
                raise ValueError('block index %d is out of range (0..%d)'
                                 % (index, count - 1))
            plan = self._plan_from_session(state.get('plan'))
            if plan is None:
                # Session written by an older/partial handle: rebuild once.
                plan = self._plan(manifest)
                self._store_session(manifest, plan)
            if index not in plan['requests']:
                raise ValueError('block %d was not requested by the active '
                                 'manifest' % index)
            digest = manifest['blocks'][index]
            expected_length = block_length(length, index)
            if len(data) != expected_length:
                raise ValueError('block %d length mismatch: expected %d bytes, '
                                 'got %d' % (index, expected_length, len(data)))
            if sha256_hex(data) != digest:
                raise ValueError('block %d SHA-256 mismatch' % index)

            targets = plan['groups'][digest]
            for target in targets:
                if self._stage_matches(target, digest, length):
                    continue  # idempotent repeat: nothing new to allocate
                self._write_stage(target, data)
            self._fsync_directory()

    def activate(self):
        """Verify and commit the complete repaired image.

        Raises ``RuntimeError`` while blocks are still missing and
        ``ValueError`` when the assembled image's rolling digest disagrees with
        the manifest.  In the latter case (and in every failure before the
        commit write) the original image is untouched.
        """
        with self._locked():
            manifest = self._load_active_manifest()
            length = manifest['length']
            chain = manifest['chain']
            expected_blocks = manifest['blocks']
            count = block_count(length)
            plan = self._plan(manifest)

            # 1. Every mismatched position must have a verified staged block.
            #    Downloaded contents were staged by put(); reuse contents are
            #    copied from the still-untouched image here, before any write.
            for i in plan['mismatch']:
                digest = expected_blocks[i]
                if self._stage_matches(i, digest, length):
                    continue
                source = plan['reuse'].get(i)
                if source is None:
                    raise RuntimeError('block %d has not been downloaded yet' % i)
                blob = self._read_image_block(source, length)
                if (len(blob) != block_length(length, i)
                        or sha256_hex(blob) != digest):
                    raise ValueError(
                        'reuse source block %d for target %d failed verification'
                        % (source, i))
                self._write_stage(i, blob)
            self._fsync_directory()

            # 2. Verify the overall rolling digest over the exact assembled
            #    block sequence (4 KiB chunks, short tail).  Nothing has been
            #    written to the image yet.
            rolling = bytes(32)
            for i in range(count):
                stage = self._stage_path(i)
                if stage.exists():
                    blob = stage.read_bytes()
                    if (len(blob) != block_length(length, i)
                            or sha256_hex(blob) != expected_blocks[i]):
                        raise ValueError('staged block %d failed verification' % i)
                else:
                    blob = self._read_image_block(i, length)
                rolling = hashlib.sha256(rolling + blob).digest()
            if rolling.hex() != chain:
                raise ValueError('repaired image rolling digest does not match '
                                 'the manifest')

            # 3. Commit: overwrite exactly the mismatched blocks in place and
            #    fsync.  The path/inode stays the initial image file.
            with self.image.open('r+b') as stream:
                for i in plan['mismatch']:
                    blob = self._stage_path(i).read_bytes()
                    stream.seek(i * CHUNK)
                    stream.write(blob)
                stream.flush()
                os.fsync(stream.fileno())
            self._fsync_directory()

            # 4. Durable committed marker, then discard staging and session.
            self._atomic_json(self.committed_path,
                              {'length': length, 'chain': chain})
            self._cleanup_staging()
            try:
                self.session_path.unlink()
            except FileNotFoundError:
                pass
            self._fsync_directory()

    def abort(self):
        """Discard all staging and the session, leaving the image untouched."""
        with self._locked():
            if self.committed_path.exists():
                self._cleanup_staging()
                raise RuntimeError('repair has already been activated')
            if not self.session_path.exists():
                raise RuntimeError('no active repair task')
            self._cleanup_staging()
            try:
                self.session_path.unlink()
            except FileNotFoundError:
                pass
            self._fsync_directory()


# ---------------------------------------------------------------------------
# LiveReplica: in-place hot standby with version-pinned block exports
# ---------------------------------------------------------------------------

LIVE_FORMAT = 'live-replica-1'
LIVE_MAX_NAMES = 64
LIVE_MAX_HISTORY_BLOCKS = 1024
LIVE_MAX_CHANGES = 64
_LIVE_NAME_RE = re.compile(r'[A-Za-z0-9]{1,64}')


class HistoryFull(RuntimeError):
    """Raised when deduplicated export history exceeds ``history_blocks``."""


class LiveReplica:
    """An in-place updated mirror with durable, version-pinned exports.

    The image is one fixed-length regular file (at most 64 MiB, 4096-byte
    blocks with a shortened final block).  ``apply`` overwrites the changed
    blocks directly in the image and bumps a persistent version; every export
    pins the version it was opened at and keeps streaming that exact snapshot
    block by block even across later updates.  Superseded bytes still needed
    by an export's unacknowledged cursor are retained as content-addressed
    history files, deduplicated by ``(block index, bytes)`` and bounded by
    ``history_blocks`` distinct pairs.

    All auxiliary files are flat siblings of the image with one fixed prefix;
    no whole image is ever loaded and nothing is staged outside the
    directory.  Every call is serialized across processes by an ``flock``.
    A multi-block apply writes an undo journal before touching the image; if
    the process is SIGKILLed mid-write, reopening rolls the partial image
    back to the old version (or completes the cleanup if the version commit
    already landed), so version and file are always consistent on reopen.
    """

    def __init__(self, image, history_blocks):
        self.image = Path(image)
        if not self.image.is_file():
            raise ValueError('image must be an existing regular file: %r' % (image,))
        size = self.image.stat().st_size
        if isinstance(size, bool) or not isinstance(size, int) or size < 0:
            raise ValueError('image size must be a non-negative integer')
        if size > MAX_IMAGE_SIZE:
            raise ValueError('image length %d exceeds the 64 MiB limit' % size)
        if isinstance(history_blocks, bool) or not isinstance(history_blocks, int):
            raise ValueError('history_blocks must be an integer in [0, 1024]')
        if not 0 <= history_blocks <= LIVE_MAX_HISTORY_BLOCKS:
            raise ValueError('history_blocks must be in [0, 1024], got %r'
                             % (history_blocks,))
        self.history_blocks = history_blocks
        self.length = size
        self.block_count = block_count(size)
        self.directory = self.image.parent

        # A fixed-width prefix derived from the absolute image path keeps
        # auxiliary file names short even when the image name is long and
        # makes two handles for the same image share one state directory.
        path_key = hashlib.sha256(os.path.abspath(str(self.image)).encode('utf-8')).hexdigest()[:16]
        self._base = '.lr' + path_key
        self.lock_path = self.directory / (self._base + '.lock')
        self.state_path = self.directory / (self._base + '.state.json')
        self.state_tmp_path = self.directory / (self._base + '.state.json.tmp')
        self.txn_path = self.directory / (self._base + '.txn.json')
        self.txn_tmp_path = self.directory / (self._base + '.txn.json.tmp')

        with self._locked():
            state = self._read_state_file()
            if state is None:
                state = {
                    'format': LIVE_FORMAT,
                    'length': size,
                    'quota': history_blocks,
                    'version': 0,
                    'exports': {},
                    'hist': {},
                    'log': [],
                }
                self._write_state(state)
            else:
                self._validate_state(state)
                if state['quota'] != history_blocks:
                    raise ValueError(
                        'reopened LiveReplica quota %d differs from the stored '
                        'quota %d; reopening must not change the quota'
                        % (history_blocks, state['quota']))
            self._recover_locked(state)

    # ------------------------------------------------------------------ locking

    @contextmanager
    def _locked(self):
        fd = os.open(str(self.lock_path), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(fd)

    def _fsync_directory(self):
        try:
            fd = os.open(str(self.directory), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    @staticmethod
    def _unlink_quiet(path):
        try:
            path.unlink()
        except FileNotFoundError:
            pass

    def _scan_names(self, prefix):
        """Yield entry names in the directory starting with *prefix*."""
        try:
            entries = list(os.scandir(self.directory))
        except OSError:
            return
        for entry in entries:
            if entry.name.startswith(prefix):
                yield entry

    def _remove_matching(self, prefix):
        for entry in self._scan_names(prefix):
            try:
                if entry.is_file(follow_symlinks=False):
                    os.unlink(entry.path)
            except FileNotFoundError:
                pass

    def _atomic_json(self, path, payload, tmp_path):
        with tmp_path.open('w', encoding='utf-8') as out:
            json.dump(payload, out, separators=(',', ':'), ensure_ascii=True)
            out.flush()
            os.fsync(out.fileno())
        os.replace(str(tmp_path), str(path))
        self._fsync_directory()

    # ------------------------------------------------------------- file naming

    def _undo_path(self, index):
        return self.directory / ('%s.undo.%d' % (self._base, index))

    def _hist_name(self, index, digest):
        return '%s.hist.%d.%s' % (self._base, index, digest)

    def _hist_path(self, index, digest):
        return self.directory / self._hist_name(index, digest)

    # ------------------------------------------------------------- state I/O

    def _read_state_file(self):
        try:
            with self.state_path.open('r', encoding='utf-8') as handle:
                return json.load(handle)
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as exc:
            raise RuntimeError('LiveReplica state is unreadable: %s' % exc)

    def _write_state(self, state):
        self._atomic_json(self.state_path, state, self.state_tmp_path)

    @staticmethod
    def _check_name(name):
        if not isinstance(name, str) or _LIVE_NAME_RE.fullmatch(name) is None:
            raise ValueError(
                'export name must be 1..64 ASCII letters or digits: %r' % (name,))

    def _validate_state(self, state):
        if not isinstance(state, dict) or state.get('format') != LIVE_FORMAT:
            raise RuntimeError('LiveReplica state is missing or corrupt')
        if state.get('length') != self.length:
            raise RuntimeError('LiveReplica image length does not match state')
        quota = state.get('quota')
        if (isinstance(quota, bool) or not isinstance(quota, int)
                or not 0 <= quota <= LIVE_MAX_HISTORY_BLOCKS):
            raise RuntimeError('LiveReplica stored quota is corrupt')
        version = state.get('version')
        if (isinstance(version, bool) or not isinstance(version, int)
                or version < 0):
            raise RuntimeError('LiveReplica stored version is corrupt')
        exports = state.get('exports')
        if not isinstance(exports, dict):
            raise RuntimeError('LiveReplica export table is corrupt')
        for name, record in exports.items():
            if not isinstance(name, str) or _LIVE_NAME_RE.fullmatch(name) is None:
                raise RuntimeError('LiveReplica stored export name is corrupt')
            if not isinstance(record, dict):
                raise RuntimeError('LiveReplica export record is corrupt')
            pinned = record.get('v')
            cursor = record.get('cur')
            if (isinstance(pinned, bool) or not isinstance(pinned, int)
                    or not 0 <= pinned <= version):
                raise RuntimeError('LiveReplica export pin is corrupt')
            if (isinstance(cursor, bool) or not isinstance(cursor, int)
                    or not 0 <= cursor <= self.block_count):
                raise RuntimeError('LiveReplica export cursor is corrupt')
        hist = state.get('hist')
        if not isinstance(hist, dict):
            raise RuntimeError('LiveReplica history index is corrupt')
        log = state.get('log', [])
        if not isinstance(log, list):
            raise RuntimeError('LiveReplica version log is corrupt')
        for record in log:
            if (not isinstance(record, list) or len(record) != 2
                    or isinstance(record[0], bool) or not isinstance(record[0], int)):
                raise RuntimeError('LiveReplica version log record is corrupt')
            for change in record[1]:
                if (not isinstance(change, list) or len(change) != 2
                        or isinstance(change[0], bool)
                        or not isinstance(change[0], int)
                        or not isinstance(change[1], str)):
                    raise RuntimeError('LiveReplica version log change is corrupt')

    def _load_state_locked(self):
        """Load and validate state, running crash recovery if a txn exists."""
        state = self._read_state_file()
        if not isinstance(state, dict):
            raise RuntimeError('LiveReplica state is missing or corrupt')
        self._validate_state(state)
        self._recover_locked(state)
        return state

    # ----------------------------------------------------- crash recovery

    def _sweep_hist(self, state):
        """Delete history files not referenced by the committed state."""
        expected = set()
        for filename in state.get('hist', {}).values():
            if isinstance(filename, str):
                expected.add(filename)
        prefix = self._base + '.hist.'
        for entry in self._scan_names(prefix):
            if entry.name not in expected:
                self._unlink_quiet(self.directory / entry.name)

    def _discard_txn_files(self, changes):
        for index in changes:
            self._unlink_quiet(self._undo_path(index))
        self._unlink_quiet(self.txn_path)
        self._fsync_directory()

    def _rollback_image(self, changes):
        """Restore the pre-update bytes recorded in the undo journal."""
        with self.image.open('r+b') as stream:
            for index in sorted(changes):
                try:
                    old_bytes = self._undo_path(index).read_bytes()
                except OSError:
                    raise RuntimeError(
                        'cannot roll back block %d: undo record missing' % index)
                expected_length = block_length(self.length, index)
                if len(old_bytes) != expected_length:
                    raise RuntimeError(
                        'undo record for block %d has wrong length' % index)
                stream.seek(index * CHUNK)
                stream.write(old_bytes)
            stream.flush()
            os.fsync(stream.fileno())

    def _recover_locked(self, state):
        """Converge a killed apply to one consistent side.

        A transaction journal exists only while an apply is in flight.
        State version ``to`` means the version commit landed after all image
        writes, so only journal cleanup remains; state version ``from``
        means the commit never landed and the partial image is rolled back
        from the per-block undo records.
        """
        self._unlink_quiet(self.state_tmp_path)
        self._unlink_quiet(self.txn_tmp_path)

        txn = None
        if self.txn_path.exists():
            try:
                with self.txn_path.open('r', encoding='utf-8') as handle:
                    txn = json.load(handle)
                from_version = int(txn['from'])
                to_version = int(txn['to'])
                changes = [int(i) for i in txn['changes']]
            except (OSError, ValueError, KeyError, TypeError):
                raise RuntimeError(
                    'LiveReplica transaction journal is unreadable')

            current_version = state['version']
            if current_version == to_version:
                self._discard_txn_files(changes)
                self._sweep_hist(state)
            elif current_version == from_version:
                self._rollback_image(changes)
                self._discard_txn_files(changes)
                self._sweep_hist(state)
            else:
                raise RuntimeError(
                    'LiveReplica transaction version %d->%d is inconsistent '
                    'with committed version %d'
                    % (from_version, to_version, current_version))
            return

        # Death before the journal was committed: only harmless leftovers.
        self._remove_matching(self._base + '.undo.')
        self._sweep_hist(state)

    # ------------------------------------------------------------- blocks

    def _read_image_block(self, index, size=None):
        if size is None:
            size = self.length
        count = block_count(size)
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError('block index must be an integer: %r' % (index,))
        if index < 0 or index >= count:
            raise ValueError('block index %d is out of range (0..%d)'
                             % (index, count - 1))
        length = block_length(size, index)
        with self.image.open('rb') as stream:
            stream.seek(index * CHUNK)
            data = stream.read(length)
        if len(data) != length:
            raise ValueError('short read while accessing image block %d' % index)
        return data

    def read_block(self, index):
        """Return the current image block *index* (short tail kept short)."""
        return self._read_image_block(index)

    def _pinned_block(self, state, record, index):
        """Return block *index* as it was at an export's pinned version.

        The compact version log records, for every committed update, the
        pre-update SHA-256 of each touched block.  The first commit after
        the pin that touches *index* therefore identifies the exact bytes
        the export opened with; those bytes are stored in the deduplicated
        history set.  If no later commit touched the block, the current
        image still holds the pinned bytes.
        """
        pinned_version = record['v']
        old_digest = None
        for new_version, changes in state.get('log', []):
            if new_version <= pinned_version:
                continue
            for block_index, digest in changes:
                if block_index == index:
                    old_digest = digest
                    break
            if old_digest is not None:
                break
        if old_digest is None:
            return self._read_image_block(index)
        path = self._hist_path(index, old_digest)
        try:
            data = path.read_bytes()
        except OSError:
            raise RuntimeError(
                'retained history for block %d is missing (%s)'
                % (index, path.name))
        if len(data) != block_length(self.length, index):
            raise RuntimeError('retained history block %d has wrong length'
                               % index)
        return data

    # ------------------------------------------------------------- exports

    def revision(self):
        """Current committed version; the initial image is version 0."""
        with self._locked():
            state = self._load_state_locked()
            return state['version']

    def open_export(self, name):
        """Pin *name* to the current version and return that version.

        Block numbering and the delivery cursor start at 0.  Reopening an
        existing name returns its original pinned version and cursor.  At
        most ``LIVE_MAX_NAMES`` distinct names are allowed; names are
        1..64 ASCII letters or digits.
        """
        self._check_name(name)
        with self._locked():
            state = self._load_state_locked()
            exports = state['exports']
            existing = exports.get(name)
            if existing is not None:
                return existing['v']
            if len(exports) >= LIVE_MAX_NAMES:
                raise ValueError('at most %d export names are allowed'
                                 % LIVE_MAX_NAMES)
            exports[name] = {'v': state['version'], 'cur': 0}
            self._write_state(state)
            return state['version']

    def next_block(self, name):
        """Return the current unacknowledged ``(index, bytes)`` for *name*.

        Returns ``None`` once every block of the pinned snapshot has been
        delivered and acknowledged.  The bytes are the snapshot at the
        version the export pinned, never the newer current image.
        """
        self._check_name(name)
        with self._locked():
            state = self._load_state_locked()
            record = state['exports'].get(name)
            if record is None:
                raise ValueError('unknown export name: %r' % (name,))
            index = record['cur']
            if index >= self.block_count:
                return None
            return index, self._pinned_block(state, record, index)

    def ack(self, name, index):
        """Persistently advance export *name* past block *index*.

        ``index`` must equal the current unacknowledged block; acknowledging
        a block already passed by the cursor is a durable no-op (idempotent
        retry); skipping ahead or addressing an unknown export raises
        ``ValueError``.
        """
        self._check_name(name)
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError('block index must be an integer: %r' % (index,))
        if index < 0:
            raise ValueError('block index must be non-negative: %r' % (index,))
        with self._locked():
            state = self._load_state_locked()
            record = state['exports'].get(name)
            if record is None:
                raise ValueError('unknown export name: %r' % (name,))
            cursor = record['cur']
            if index < cursor:
                return  # repeated confirmation of an already confirmed block
            if index > cursor:
                raise ValueError(
                    'ack block %d skips the current unacknowledged block %d '
                    'for export %r' % (index, cursor, name))
            if index >= self.block_count:
                raise ValueError('block index %d is out of range (0..%d)'
                                 % (index, self.block_count - 1))
            record['cur'] = cursor + 1
            self._write_state(state)

    # --------------------------------------------------------------- apply

    def apply(self, expected, changes, observe=None):
        """Apply a version-checked, in-place block update.

        *expected* must equal the current revision or ``ValueError``.
        *changes* maps 1..64 valid block indices to the exact whole-block
        bytes (the final block keeps its shortened length) and must contain
        at least one real difference.  The post-update history occupancy of
        every export's unacknowledged blocks is deduplicated by
        ``(index, bytes)`` against the updated current content; pairs equal
        to the new current bytes cost nothing.  Overflow raises
        ``HistoryFull`` with image, version and exports untouched.

        On success the image already contains the new bytes and the returned
        revision is ``expected + 1``.  For a multi-block write *observe* is
        called exactly once, synchronously, after the first actually changed
        block has reached the image file and before the remaining changed
        blocks are written.
        """
        if isinstance(expected, bool) or not isinstance(expected, int):
            raise ValueError('expected version must be an integer: %r'
                             % (expected,))
        if not isinstance(changes, dict):
            raise ValueError('changes must be a mapping of block index to '
                             'whole-block bytes')
        if not 1 <= len(changes) <= LIVE_MAX_CHANGES:
            raise ValueError('changes must contain between 1 and %d blocks'
                             % LIVE_MAX_CHANGES)
        if observe is not None and not callable(observe):
            raise ValueError('observe must be callable or None')

        normalized = {}
        for index, data in changes.items():
            if isinstance(index, bool) or not isinstance(index, int):
                raise ValueError('block index must be an integer: %r' % (index,))
            if index < 0 or index >= self.block_count:
                raise ValueError('block index %d is out of range (0..%d)'
                                 % (index, self.block_count - 1))
            if not isinstance(data, (bytes, bytearray)):
                raise ValueError('block %d data must be bytes' % index)
            data = bytes(data)
            wanted = block_length(self.length, index)
            if len(data) != wanted:
                raise ValueError(
                    'block %d length mismatch: expected %d bytes, got %d'
                    % (index, wanted, len(data)))
            normalized[index] = data

        with self._locked():
            state = self._load_state_locked()
            current_version = state['version']
            if expected != current_version:
                raise ValueError(
                    'stale version: expected %d but current revision is %d'
                    % (expected, current_version))

            # Read the pre-update bytes of every touched block: they drive
            # both change detection and the undo journal.
            old_bytes = {}
            actual = []
            for index in sorted(normalized):
                before = self._read_image_block(index)
                old_bytes[index] = before
                if before != normalized[index]:
                    actual.append(index)
            if not actual:
                raise ValueError('changes contain no actual modification')

            # Compute the projected post-update history occupancy.  Only
            # unacknowledged export blocks are considered; pinned bytes equal
            # to the projected current block are served by the image and do
            # not count.  The dedup set is keyed by the exact (index, bytes).
            quota = state['quota']
            occupancy = {}
            projected = normalized
            for record in state['exports'].values():
                cursor = record['cur']
                if cursor >= self.block_count:
                    continue
                for index in range(cursor, self.block_count):
                    pinned = self._pinned_block(state, record, index)
                    if index in projected:
                        current = projected[index]
                    else:
                        current = self._read_image_block(index)
                    if pinned == current:
                        continue
                    pair = (index, pinned)
                    if pair not in occupancy:
                        occupancy[pair] = pinned
                        if len(occupancy) > quota:
                            raise HistoryFull(
                                'history occupancy %d distinct (block, bytes) '
                                'pairs exceeds history_blocks quota %d'
                                % (len(occupancy), quota))

            # Admit the update: materialize every new deduplicated history
            # pair durably.  Files are content-addressed and immutable.
            hist_index = dict(state.get('hist', {}))
            new_hist = {}
            for pair, data in occupancy.items():
                index = pair[0]
                digest = hashlib.sha256(data).hexdigest()
                key = '%d:%s' % (index, digest)
                filename = self._hist_name(index, digest)
                new_hist[key] = filename
                if key in hist_index and self._hist_path(index, digest).exists():
                    continue
                temporary = self.directory / (filename + '.writetmp')
                with temporary.open('wb') as out:
                    out.write(data)
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(str(temporary), str(self.directory / filename))
            self._fsync_directory()

            # Persist the undo journal (old block bytes) before any image
            # write; its atomic JSON record is the transaction marker.
            for index in actual:
                undo = self._undo_path(index)
                with undo.open('wb') as out:
                    out.write(old_bytes[index])
                    out.flush()
                    os.fsync(out.fileno())
            self._fsync_directory()
            journal = {
                'format': LIVE_FORMAT,
                'from': current_version,
                'to': current_version + 1,
                'changes': actual,
            }
            self._atomic_json(self.txn_path, journal, self.txn_tmp_path)

            # In-place commit window.  The observe hook fires once at the
            # specified point: after the first really changed block is in the
            # image and before any later changed block is touched.
            stream = self.image.open('r+b')
            try:
                observed = False
                for index in actual:
                    stream.seek(index * CHUNK)
                    stream.write(normalized[index])
                    stream.flush()
                    if not observed:
                        os.fsync(stream.fileno())
                        observed = True
                        if observe is not None:
                            observe()
                stream.flush()
                os.fsync(stream.fileno())
            finally:
                stream.close()

            # Version commit: the atomic state replacement is the single
            # commit point for revision, history index and the lineage log.
            new_state = dict(state)
            new_state['version'] = current_version + 1
            new_state['hist'] = new_hist
            log = list(state.get('log', []))
            log.append([
                current_version + 1,
                [[index, hashlib.sha256(old_bytes[index]).hexdigest()]
                 for index in actual],
            ])
            active_pins = [record['v']
                           for record in state['exports'].values()
                           if record['cur'] < self.block_count]
            if active_pins:
                oldest_pin = min(active_pins)
                log = [entry for entry in log if entry[0] > oldest_pin]
            else:
                log = []
            new_state['log'] = log
            self._write_state(new_state)

            # Commit landed: remove the undo journal and prune history files
            # no longer referenced by the committed occupancy.
            self._discard_txn_files(actual)
            self._sweep_hist(new_state)
            return current_version + 1
