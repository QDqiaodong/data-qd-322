"""Manage one cooperative subprocess slot and hand it off on process exit."""
import errno
import fcntl
import hashlib
import json
import os
import select
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path


class WorkerFailed(RuntimeError):
    pass


class QueueBusy(RuntimeError):
    """Another live controller already drives the queue's digest slot."""


class StreamFull(RuntimeError):
    """A new block falls outside the stream's reception window."""


class Slot:
    def __init__(self, directory):
        self.root = Path(directory).resolve()
        self._child = None
        self._state = None

    def _reply(self):
        stream = self._child.stdout
        if not select.select([stream], [], [], 3)[0]:
            raise WorkerFailed('worker reply timed out')
        reply = os.read(stream.fileno(), 1)
        if reply not in (b'R', b'M', b'D'):
            raise WorkerFailed('worker closed without acknowledgment')
        return reply

    def start(self, source, label):
        if self._child is not None:
            raise WorkerFailed('execution slot is occupied')
        if not isinstance(label, str) or not label.isascii() or not label.isalnum():
            raise ValueError('expected an alphanumeric job label')
        self._state = self.root / (label + '.json')
        worker = Path(__file__).resolve().with_name('worker.py')
        self._child = subprocess.Popen([sys.executable, '-B', str(worker), str(source), str(self._state)],
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
        try:
            if self._reply() != b'R':
                raise WorkerFailed('missing readiness acknowledgment')
        except BaseException:
            self.close()
            raise

    def step(self):
        if self._child is None:
            raise WorkerFailed('no job started')
        self._child.stdin.write(b'S')
        return self._reply() == b'D'

    def checkpoint_and_release(self):
        if self._child is None:
            raise WorkerFailed('no job started')
        try:
            self._child.stdin.write(b'Y')
            if self._child.wait(timeout=3) != 0:
                raise WorkerFailed('worker failed to checkpoint')
            return json.loads(self._state.read_text())
        finally:
            self.close()

    def close(self):
        if self._child is None:
            return
        child = self._child
        if child.poll() is None:
            child.kill()
            child.wait()
        child.stdin.close()
        child.stdout.close()
        self._child = None


# ---------------------------------------------------------------------------
# Durable, multi-controller job queue
# ---------------------------------------------------------------------------

_MAX_LABEL = 64
_MAX_INPUT = 64 * 1024 * 1024
_MAX_JOBS = 64
_MAX_DEPS = 8
_BLOCK = 4096
_MIN_STREAM = 1
_MAX_AHEAD = 8
_HEX64 = set('0123456789abcdef')
_META = 'registry.json'
_META_LOCK = 'registry.lock'
_SLOT_LOCK = 'slot.lock'
_JOBS_DIR = 'jobs'
_PAYLOAD_ROOT = 'stream-payload'
_TERMINAL_FAILURES = ('blocked', 'input_changed', 'bad_chain')


def _atomic_write_json(path, payload):
    temporary = path.with_name(path.name + '.tmp')
    with temporary.open('w') as out:
        json.dump(payload, out)
        out.flush()
        os.fsync(out.fileno())
    temporary.replace(path)
    try:
        directory = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    except OSError:
        pass


def _valid_label(label):
    return (isinstance(label, str) and 0 < len(label) <= _MAX_LABEL
            and label.isascii() and label.isalnum())


class _InputChanged(Exception):
    """The registered source identity no longer matches the file on disk."""


class JobQueue:
    """Persistent queue of rolling-digest jobs, safe across controller restarts.

    Multiple short-lived controllers may open the same root.  An OS advisory
    lock guarantees that only one digest subprocess ever works at a time; the
    lock is released by the kernel when a controller dies, so a killed front
    end can never occupy the slot permanently.
    """

    def __init__(self, root):
        self.root = Path(root).resolve()
        if not self.root.is_dir():
            raise ValueError('queue root must be an existing directory')
        self.jobs_dir = self.root / _JOBS_DIR
        self.jobs_dir.mkdir(exist_ok=True)
        self._meta_fd = None
        self._slot_fd = None

    def close(self):
        for name in ('_slot_fd', '_meta_fd'):
            fd = getattr(self, name)
            if fd is not None:
                os.close(fd)
                setattr(self, name, None)

    # -- locking -----------------------------------------------------------

    @contextmanager
    def _meta_lock(self):
        # One cached descriptor per controller; flock() is reentrant for the
        # same open file description, so nested acquisitions stay safe.
        if self._meta_fd is None:
            self._meta_fd = os.open(str(self.root / _META_LOCK),
                                    os.O_RDWR | os.O_CREAT, 0o600)
        fcntl.flock(self._meta_fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(self._meta_fd, fcntl.LOCK_UN)

    def _acquire_slot(self):
        if self._slot_fd is None:
            self._slot_fd = os.open(str(self.root / _SLOT_LOCK),
                                    os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(self._slot_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EACCES):
                raise QueueBusy('another controller is driving the queue')
            raise

    def _release_slot(self):
        if self._slot_fd is not None:
            try:
                fcntl.flock(self._slot_fd, fcntl.LOCK_UN)
            except OSError:
                pass

    # -- registry ----------------------------------------------------------

    def _load_registry(self):
        path = self.root / _META
        if not path.exists():
            return {'order': [], 'jobs': {}}
        return json.loads(path.read_text())

    def _store_registry(self, payload):
        _atomic_write_json(self.root / _META, payload)

    def _progress_path(self, label):
        return self.jobs_dir / (label + '.state.json')

    @staticmethod
    def _refresh(registry):
        """Propagate terminal failure over the dependency graph (fixpoint).

        A pending job becomes blocked when a dependency is blocked or
        input_changed, or when a finished dependency produced a chain other
        than the one the job registered against.
        """
        jobs = registry['jobs']
        changed = True
        while changed:
            changed = False
            for label in registry['order']:
                job = jobs[label]
                if job['state'] != 'pending':
                    continue
                for dep, expected in job['after'].items():
                    dep_job = jobs[dep]
                    dep_state = dep_job['state']
                    if dep_state in _TERMINAL_FAILURES:
                        job['state'] = 'blocked'
                        changed = True
                        break
                    if dep_state == 'done' and dep_job['chain'] != expected:
                        job['state'] = 'blocked'
                        changed = True
                        break

    # -- public API --------------------------------------------------------

    def _validate_after(self, after):
        deps = {}
        if after is None:
            return deps
        if not isinstance(after, dict):
            raise ValueError('after must be a mapping of labels to expected chains')
        if len(after) > _MAX_DEPS:
            raise ValueError('at most 8 dependencies are allowed')
        for dep, expected in after.items():
            if not _valid_label(dep):
                raise ValueError('dependency labels must be alphanumeric and <= 64 chars')
            if not (isinstance(expected, str) and len(expected) == 64
                    and all(ch in _HEX64 for ch in expected)):
                raise ValueError('expected chain must be 64 lowercase hex characters')
            deps[dep] = expected
        return deps

    def submit(self, label, source, after=None, *, retain_manifest=False):
        if not _valid_label(label):
            raise ValueError('label must be 1..64 ASCII alphanumeric characters')
        if not isinstance(retain_manifest, bool):
            raise ValueError('retain_manifest must be a boolean')
        source = Path(source)
        if not source.is_file():
            raise ValueError('source must be an existing regular file')
        source = source.resolve()
        size = source.stat().st_size
        if size > _MAX_INPUT:
            raise ValueError('source must be at most 64 MiB')
        deps = self._validate_after(after)
        with self._meta_lock():
            registry = self._load_registry()
            if label in registry['jobs']:
                raise ValueError('label already registered: %r' % label)
            if len(registry['order']) >= _MAX_JOBS:
                raise ValueError('the queue already holds the maximum of 64 jobs')
            for dep in deps:
                if dep not in registry['jobs']:
                    raise ValueError('unknown dependency label: %r' % dep)
            identity = hashlib.sha256(source.read_bytes()).hexdigest()
            registry['jobs'][label] = {
                'kind': 'file',
                'source': str(source),
                'identity': identity,
                'length': size,
                'after': deps,
                'state': 'pending',
                'chain': None,
                'retain_manifest': retain_manifest,
            }
            registry['order'].append(label)
            self._refresh(registry)
            self._store_registry(registry)

    @staticmethod
    def _validate_manifest(manifest):
        if not isinstance(manifest, dict) or set(manifest) != {'length', 'blocks', 'chain'}:
            raise ValueError('manifest must contain exactly length, blocks and chain')
        length = manifest['length']
        if isinstance(length, bool) or not isinstance(length, int) \
                or not (_MIN_STREAM <= length <= _MAX_INPUT):
            raise ValueError('manifest length must be an integer from 1 to 64 MiB')
        blocks = manifest['blocks']
        count = (length + _BLOCK - 1) // _BLOCK
        if not isinstance(blocks, list) or not blocks or len(blocks) != count:
            raise ValueError('manifest blocks must be a list with one digest per block')
        for digest in blocks:
            if not (isinstance(digest, str) and len(digest) == 64
                    and all(ch in _HEX64 for ch in digest)):
                raise ValueError('every block digest must be 64 lowercase hex characters')
        chain = manifest['chain']
        if not (isinstance(chain, str) and len(chain) == 64
                and all(ch in _HEX64 for ch in chain)):
            raise ValueError('manifest chain must be 64 lowercase hex characters')
        return {'length': length, 'blocks': list(blocks), 'chain': chain}

    def submit_stream(self, label, manifest, *, ahead, after=None):
        """Register a block-uploaded stream sharing the queue's single slot."""
        if not _valid_label(label):
            raise ValueError('label must be 1..64 ASCII alphanumeric characters')
        if isinstance(ahead, bool) or not isinstance(ahead, int) \
                or not (1 <= ahead <= _MAX_AHEAD):
            raise ValueError('ahead must be a non-boolean integer from 1 to 8')
        clean = self._validate_manifest(manifest)
        deps = self._validate_after(after)
        with self._meta_lock():
            registry = self._load_registry()
            if label in registry['jobs']:
                raise ValueError('label already registered: %r' % label)
            if len(registry['order']) >= _MAX_JOBS:
                raise ValueError('the queue already holds the maximum of 64 jobs')
            for dep in deps:
                if dep not in registry['jobs']:
                    raise ValueError('unknown dependency label: %r' % dep)
            registry['jobs'][label] = {
                'kind': 'stream',
                'length': clean['length'],
                'blocks': clean['blocks'],
                'chain': clean['chain'],
                'ahead': ahead,
                'after': deps,
                'state': 'pending',
            }
            registry['order'].append(label)
            self._refresh(registry)
            # The payload directory and the initial block-receipt state are
            # created before the registry commit, so a registered stream always
            # has its durable state on disk.
            self.payload_dir(label).mkdir(parents=True, exist_ok=True)
            self._write_stream_state(label, {
                'received': [],
                'position': 0,
                'chain': '0' * 64,
                'complete': False,
            })
            self._store_registry(registry)

    # -- stream intake -----------------------------------------------------

    def payload_dir(self, label):
        return self.root / _PAYLOAD_ROOT / label

    def _stream_state_path(self, label):
        return self.jobs_dir / (label + '.stream.json')

    def _payload_path(self, label, index):
        return self.payload_dir(label) / ('%08d.blk' % index)

    def _write_stream_state(self, label, record):
        _atomic_write_json(self.jobs_dir / (label + '.stream.json'), record)

    def _load_stream_state(self, label):
        return json.loads(self._stream_state_path(label).read_text())

    def _sweep_payload(self, label, state):
        """Remove stale temporary files and payloads of consumed blocks."""
        directory = self.payload_dir(label)
        if not directory.is_dir():
            directory.mkdir(parents=True, exist_ok=True)
            return
        consumed = state['position'] // _BLOCK
        for entry in directory.iterdir():
            name = entry.name
            stale = name.endswith('.tmp')
            if not stale:
                try:
                    stale = name.endswith('.blk') and int(name[:-4]) < consumed
                except ValueError:
                    stale = True
            if stale:
                try:
                    entry.unlink()
                except FileNotFoundError:
                    pass

    def _purge_payload(self, label):
        """Remove every payload file of a stream (terminal failure)."""
        directory = self.payload_dir(label)
        if not directory.is_dir():
            return
        for entry in directory.iterdir():
            if entry.is_file():
                try:
                    entry.unlink()
                except FileNotFoundError:
                    pass

    def put_block(self, label, index, data):
        """Accept one block of a registered stream inside its window."""
        if not _valid_label(label):
            raise ValueError('unknown label: %r' % label)
        if isinstance(index, bool) or not isinstance(index, int) or index < 0:
            raise ValueError('block index must be a non-negative integer')
        if not isinstance(data, (bytes, bytearray)):
            raise ValueError('block data must be bytes')
        data = bytes(data)
        with self._meta_lock():
            registry = self._load_registry()
            job = registry['jobs'].get(label)
            if job is None or job.get('kind') != 'stream':
                raise ValueError('unknown stream label: %r' % label)
            count = len(job['blocks'])
            if index >= count:
                raise ValueError('block index %d is out of range' % index)
            expected_length = _BLOCK if index < count - 1 else (
                job['length'] - (count - 1) * _BLOCK)
            if len(data) != expected_length:
                raise ValueError('block %d must be exactly %d bytes'
                                 % (index, expected_length))
            if hashlib.sha256(data).hexdigest() != job['blocks'][index]:
                raise ValueError('block digest does not match the manifest')

            state = self._load_stream_state(label)
            self._sweep_payload(label, state)
            if index in state['received']:
                # A legal retransmission of an already received (or already
                # consumed) block is a durable no-op.
                return False
            if job['state'] in _TERMINAL_FAILURES or job['state'] == 'done':
                raise RuntimeError('stream %r is in terminal state %r'
                                   % (label, job['state']))
            first_unconsumed = state['position'] // _BLOCK
            if not (first_unconsumed <= index <= first_unconsumed + job['ahead']):
                raise StreamFull('block %d is outside the reception window' % index)

            target = self._payload_path(label, index)
            temporary = target.with_name(target.name + '.tmp')
            with temporary.open('wb') as out:
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            temporary.replace(target)
            try:
                directory = os.open(str(self.payload_dir(label)), os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            except OSError:
                pass
            self._write_stream_state(label, {
                'received': sorted(state['received'] + [index]),
                'position': state['position'],
                'chain': state['chain'],
                'complete': False,
            })
            return True

    def stream_checkpoint(self, label):
        """Return the durable ``(consumed bytes, rolling digest)`` of a stream."""
        if not _valid_label(label):
            raise ValueError('unknown label: %r' % label)
        with self._meta_lock():
            registry = self._load_registry()
            job = registry['jobs'].get(label)
            if job is None or job.get('kind') != 'stream':
                raise ValueError('unknown stream label: %r' % label)
            state = self._load_stream_state(label)
            return state['position'], state['chain']

    def status(self, label):
        if not _valid_label(label):
            raise ValueError('unknown label: %r' % label)
        with self._meta_lock():
            registry = self._load_registry()
            job = registry['jobs'].get(label)
            if job is None:
                raise ValueError('unknown label: %r' % label)
            self._refresh(registry)
            self._store_registry(registry)
            state = job['state']
            if state == 'done':
                return state, job['length'], job['chain']
            return state, None, None

    def _manifest_path(self, label):
        return self.jobs_dir / (label + '.manifest.json')

    def manifest(self, label):
        """Return the delivered block manifest for a retain-manifest done job.

        The manifest is written by the digest worker from the exact bytes it
        delivered, so it stays readable after a controller reopen or after the
        original source file has been deleted.  Jobs that never opted in or
        are not done yet return ``None``; unknown labels raise ``ValueError``.
        """
        if not _valid_label(label):
            raise ValueError('unknown label: %r' % label)
        with self._meta_lock():
            registry = self._load_registry()
            job = registry['jobs'].get(label)
            if job is None:
                raise ValueError('unknown label: %r' % label)
            if job.get('state') != 'done':
                return None
            if job.get('kind') == 'stream' or job.get('retain_manifest'):
                return json.loads(self._manifest_path(label).read_text())
            return None

    def _deps_satisfied(self, registry, job):
        return all(registry['jobs'][dep]['state'] == 'done'
                   and registry['jobs'][dep]['chain'] == expected
                   for dep, expected in job['after'].items())

    def _stream_next_ready(self, label, state):
        next_index = state['position'] // _BLOCK
        return next_index in state['received']

    def run_one(self, observe=None):
        self._acquire_slot()
        try:
            # Phase 1: confirm a result fully delivered to disk by a previous
            # controller whose run_one never returned.
            label = self._confirm_delivered(observe)
            if label is not None:
                return label

            with self._meta_lock():
                registry = self._load_registry()
                self._refresh(registry)
                self._store_registry(registry)

                # Phase 2: resume the earliest interrupted (checkpointed) job
                # whose next unit of work is already available.  A stream whose
                # next block is missing yields the slot instead of occupying it.
                target = None
                for label in registry['order']:
                    job = registry['jobs'][label]
                    if job['state'] != 'pending':
                        continue
                    if job.get('kind') == 'stream':
                        state = self._load_stream_state(label)
                        if state['position'] > 0 and not state['complete'] \
                                and self._stream_next_ready(label, state):
                            target = label
                            break
                    else:
                        progress = self._progress_path(label)
                        if progress.exists() and not _progress_complete(progress):
                            target = label
                            break

                # Phase 3: otherwise take the earliest pending job whose
                # dependencies are all satisfied (and, for streams, whose next
                # block has been received).
                if target is None:
                    for label in registry['order']:
                        job = registry['jobs'][label]
                        if job['state'] != 'pending' \
                                or not self._deps_satisfied(registry, job):
                            continue
                        if job.get('kind') == 'stream':
                            state = self._load_stream_state(label)
                            if not self._stream_next_ready(label, state):
                                continue
                        target = label
                        break

                if target is None:
                    return None

                if registry['jobs'][target].get('kind') == 'stream':
                    return self._execute_stream(target, observe)

                # A changed input can never reuse the registered progress.
                try:
                    current = self._current_hash(registry['jobs'][target])
                except _InputChanged:
                    self._mark_input_changed(registry, target)
                    return target
                if current != registry['jobs'][target]['identity']:
                    self._mark_input_changed(registry, target)
                    return target

            return self._execute(target, observe)
        finally:
            self._release_slot()

    # -- internals ---------------------------------------------------------

    def _current_hash(self, job):
        source = Path(job['source'])
        if not source.is_file() or source.stat().st_size != job['length']:
            raise _InputChanged()
        return hashlib.sha256(source.read_bytes()).hexdigest()

    def _mark_input_changed(self, registry, label):
        job = registry['jobs'][label]
        job['state'] = 'input_changed'
        job['chain'] = None
        progress = self._progress_path(label)
        if progress.exists():
            progress.unlink()
        self._refresh(registry)
        self._store_registry(registry)

    def _complete_record(self, label, job):
        """Return a complete durable checkpoint record, or ``None``."""
        if job.get('kind') == 'stream':
            path = self._stream_state_path(label)
        else:
            path = self._progress_path(label)
        if not path.exists():
            return None
        try:
            record = json.loads(path.read_text())
        except (ValueError, OSError):
            return None
        if record.get('complete'):
            return record
        return None

    def _confirm_delivered(self, observe):
        """Finalize a pending job whose durable checkpoint is already complete."""
        with self._meta_lock():
            registry = self._load_registry()
            label = None
            saved = None
            for candidate in registry['order']:
                if registry['jobs'][candidate]['state'] != 'pending':
                    continue
                record = self._complete_record(
                    candidate, registry['jobs'][candidate])
                if record is not None:
                    label, saved = candidate, record
                    break
            if label is None:
                return None
            job = registry['jobs'][label]
            if job.get('kind') == 'stream':
                # A complete record whose rolling digest does not match the
                # registered manifest can never be delivered.
                if saved['chain'] != job['chain']:
                    self._mark_bad_chain(registry, label)
                    return label
                # A complete checkpoint is always written after the manifest;
                # rebuild it from the registered manifest data if an earlier
                # crash left it missing so the result is readable at ready.
                manifest_path = self._manifest_path(label)
                if not manifest_path.exists():
                    _atomic_write_json(manifest_path, {
                        'length': job['length'],
                        'chain': saved['chain'],
                        'blocks': job['blocks'],
                    })
            if observe is not None:
                # The result is already delivered: no live subprocess exists.
                observe('ready', label, saved['position'], None)
            job['state'] = 'done'
            job['chain'] = saved['chain']
            job['length'] = saved['position']
            if job.get('kind') == 'stream':
                # The stream state stays on disk to retain block receipts;
                # only the consumed payload files are reclaimed.
                self._sweep_payload(label, {'position': job['length']})
            else:
                self._progress_path(label).unlink()
            self._refresh(registry)
            self._store_registry(registry)
            return label

    def _mark_bad_chain(self, registry, label):
        job = registry['jobs'][label]
        job['state'] = 'bad_chain'
        job['chain'] = None
        # A failed delivery leaves no payload or manifest behind; only the
        # block receipts (stream state) are retained for idempotent retransmits.
        self._purge_payload(label)
        try:
            self._manifest_path(label).unlink()
        except FileNotFoundError:
            pass
        self._refresh(registry)
        self._store_registry(registry)

    def _execute_stream(self, label, observe):
        """Consume the received contiguous prefix of one stream, block by block.

        Every consumed block advances a durable checkpoint (position plus
        rolling digest) before the observation callback, and the slot lock is
        held for the whole run even though no digest subprocess is involved.
        """
        consumed_any = False
        while True:
            with self._meta_lock():
                registry = self._load_registry()
                job = registry['jobs'][label]
                if job['state'] != 'pending':
                    return label if consumed_any else None
                state = self._load_stream_state(label)
                self._sweep_payload(label, state)
                index = state['position'] // _BLOCK
                if index not in state['received']:
                    # Missing block: give the slot back; later runnable jobs
                    # (including ones registered after this stream) proceed.
                    return label if consumed_any else None
                payload = self._payload_path(label, index)
                data = payload.read_bytes()
                # Re-verify the staged payload against the registered manifest:
                # metadata never stores recoverable encodings of the bytes.
                if hashlib.sha256(data).hexdigest() != job['blocks'][index]:
                    self._mark_bad_chain(registry, label)
                    return label
                chain = hashlib.sha256(
                    bytes.fromhex(state['chain']) + data).digest()
                position = state['position'] + len(data)
                final = index == len(job['blocks']) - 1
                if final and chain.hex() != job['chain']:
                    # Correct block digests but a wrong rolling digest: the
                    # delivered bytes can never match the registered result.
                    self._write_stream_state(label, {
                        'received': state['received'],
                        'position': position,
                        'chain': chain.hex(),
                        'complete': False,
                    })
                    self._mark_bad_chain(registry, label)
                    return label
                complete = final
                if complete:
                    # The manifest and the complete checkpoint land durably
                    # before the registry finalization and the ready event, so
                    # a reopened queue always finds a readable result.
                    _atomic_write_json(self._manifest_path(label), {
                        'length': job['length'],
                        'chain': chain.hex(),
                        'blocks': job['blocks'],
                    })
                self._write_stream_state(label, {
                    'received': state['received'],
                    'position': position,
                    'chain': chain.hex(),
                    'complete': complete,
                })
                # Durable state first: a crash here resumes from this block's
                # successor; the now-consumed payload is reclaimed afterwards.
                try:
                    payload.unlink()
                except FileNotFoundError:
                    pass
                if complete:
                    job['state'] = 'done'
                    job['chain'] = chain.hex()
                    job['length'] = position
                    self._refresh(registry)
                    self._store_registry(registry)
                    # The stream state file is retained as the durable block
                    # receipt; only payload files are reclaimed.
                    self._sweep_payload(label, {'position': position})
                consumed_any = True

            if complete:
                if observe is not None:
                    # Streams have no digest subprocess; the pid stays None.
                    observe('ready', label, position, None)
                return label
            if observe is not None:
                observe('progress', label, position, None)

    def _execute(self, label, observe):
        worker = Path(__file__).resolve().with_name('worker.py')
        with self._meta_lock():
            registry = self._load_registry()
            job = registry['jobs'][label]
            source = Path(job['source'])
            progress = self._progress_path(label)

        worker_cmd = [sys.executable, '-B', str(worker), str(source), str(progress)]
        if job.get('retain_manifest'):
            # The worker writes the per-block manifest beside the checkpoint as
            # soon as the final chunk is checkpointed, before the complete
            # progress record can be finalized by a reopened controller.
            worker_cmd.append(str(self._manifest_path(label)))
        child = subprocess.Popen(worker_cmd,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                bufsize=0)
        try:
            try:
                reply = self._reply(child)
            except _InputChanged:
                # The worker itself rejected a checkpoint whose source no
                # longer matches: no result may be produced for this job.
                child.wait()
                with self._meta_lock():
                    registry = self._load_registry()
                    self._mark_input_changed(registry, label)
                return label
            if reply != b'R':
                raise WorkerFailed('missing worker readiness acknowledgment')

            while True:
                child.stdin.write(b'S')
                reply = self._reply(child)
                done = reply == b'D'
                if reply not in (b'D', b'M'):
                    raise WorkerFailed('unexpected worker reply: %r' % reply)

                # Every reported position is made durable *before* the
                # observation callback: a controller killed inside the
                # callback is replaced without recomputing this chunk.
                child.stdin.write(b'C')
                if self._reply(child) != b'K':
                    raise WorkerFailed('worker failed to checkpoint')
                record = json.loads(progress.read_text())
                position = record['position']

                if done:
                    if observe is not None:
                        # The child stays alive; ready's position is the final
                        # input length and the pid is the real subprocess pid.
                        observe('ready', label, position, child.pid)
                    child.stdin.write(b'Y')
                    if child.wait(timeout=3) != 0:
                        raise WorkerFailed('worker failed to finish')
                    with self._meta_lock():
                        registry = self._load_registry()
                        job = registry['jobs'][label]
                        job['state'] = 'done'
                        job['chain'] = record['chain']
                        job['length'] = position
                        progress.unlink()
                        self._refresh(registry)
                        self._store_registry(registry)
                    return label

                if observe is not None:
                    observe('progress', label, position, child.pid)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
            child.stdin.close()
            child.stdout.close()

    @staticmethod
    def _reply(child):
        stream = child.stdout
        if not select.select([stream], [], [], 3)[0]:
            raise WorkerFailed('worker reply timed out')
        reply = os.read(stream.fileno(), 1)
        if reply not in (b'R', b'M', b'D', b'K'):
            if child.poll() is not None and child.returncode == 3:
                raise _InputChanged('worker rejected a changed input')
            raise WorkerFailed('worker closed without acknowledgment')
        return reply


def _progress_complete(progress):
    try:
        return bool(json.loads(progress.read_text()).get('complete'))
    except (ValueError, OSError):
        return False
