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
