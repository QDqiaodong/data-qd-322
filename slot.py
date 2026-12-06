"""Manage one cooperative subprocess slot and hand it off on process exit."""
import json
import os
import select
import subprocess
import sys
from pathlib import Path


class WorkerFailed(RuntimeError):
    pass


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
