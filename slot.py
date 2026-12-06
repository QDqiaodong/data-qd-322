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
_HEX64 = set('0123456789abcdef')
_META = 'registry.json'
_META_LOCK = 'registry.lock'
_SLOT_LOCK = 'slot.lock'
_JOBS_DIR = 'jobs'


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
                    if dep_state in ('blocked', 'input_changed'):
                        job['state'] = 'blocked'
                        changed = True
                        break
                    if dep_state == 'done' and dep_job['chain'] != expected:
                        job['state'] = 'blocked'
                        changed = True
                        break

    # -- public API --------------------------------------------------------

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
        deps = {}
        if after is not None:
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
            if job.get('state') != 'done' or not job.get('retain_manifest'):
                return None
            return json.loads(self._manifest_path(label).read_text())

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

                # Phase 2: resume the earliest interrupted (checkpointed) job.
                target = None
                for label in registry['order']:
                    job = registry['jobs'][label]
                    if job['state'] != 'pending':
                        continue
                    progress = self._progress_path(label)
                    if progress.exists() and not _progress_complete(progress):
                        target = label
                        break

                # Phase 3: otherwise take the earliest pending job whose
                # dependencies are all satisfied.
                if target is None:
                    for label in registry['order']:
                        job = registry['jobs'][label]
                        if job['state'] != 'pending':
                            continue
                        if all(registry['jobs'][dep]['state'] == 'done'
                               and registry['jobs'][dep]['chain'] == expected
                               for dep, expected in job['after'].items()):
                            target = label
                            break

                if target is None:
                    return None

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

    def _confirm_delivered(self, observe):
        """Finalize a pending job whose durable checkpoint is already complete."""
        with self._meta_lock():
            registry = self._load_registry()
            label = None
            saved = None
            for candidate in registry['order']:
                if registry['jobs'][candidate]['state'] != 'pending':
                    continue
                progress = self._progress_path(candidate)
                if progress.exists():
                    try:
                        record = json.loads(progress.read_text())
                    except (ValueError, OSError):
                        continue
                    if record.get('complete'):
                        label, saved = candidate, record
                        break
            if label is None:
                return None
            if observe is not None:
                # The result is already delivered: no live subprocess exists.
                observe('ready', label, saved['position'], None)
            job = registry['jobs'][label]
            job['state'] = 'done'
            job['chain'] = saved['chain']
            job['length'] = saved['position']
            self._progress_path(label).unlink()
            self._refresh(registry)
            self._store_registry(registry)
            return label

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
