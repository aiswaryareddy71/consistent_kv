"""
rwlock.py

Python's `threading` module has no built-in reader-writer lock -- only
Lock (mutex) and RLock. This is a hand-rolled one, used so we can directly
compare it against a plain Mutex under the same workload (see
benchmarks/benchmark_locks.py).

Design: writer-preferring RWLock. Multiple readers can hold the lock
concurrently. A writer needs exclusive access (no readers, no other
writer). To avoid writer starvation under heavy read load, once a writer
is WAITING, new readers are blocked from acquiring until that writer has
run -- otherwise a continuous stream of readers could starve writers
indefinitely (a real risk in a KV store with far more GETs than SETs).
"""

import threading


class ReadWriteLock:
    def __init__(self):
        self._read_ready = threading.Condition(threading.Lock())
        self._readers = 0
        self._writer_active = False
        self._writers_waiting = 0

    def acquire_read(self):
        with self._read_ready:
            # Writer-preferring: block new readers if a writer is waiting
            # or active, so writers don't starve under constant read load.
            while self._writer_active or self._writers_waiting > 0:
                self._read_ready.wait()
            self._readers += 1

    def release_read(self):
        with self._read_ready:
            self._readers -= 1
            if self._readers == 0:
                self._read_ready.notify_all()

    def acquire_write(self):
        with self._read_ready:
            self._writers_waiting += 1
            while self._writer_active or self._readers > 0:
                self._read_ready.wait()
            self._writers_waiting -= 1
            self._writer_active = True

    def release_write(self):
        with self._read_ready:
            self._writer_active = False
            self._read_ready.notify_all()

    # Context manager helpers so call sites read cleanly:
    #   with rwlock.read_lock(): ...
    #   with rwlock.write_lock(): ...
    def read_lock(self):
        return _ReadLockCtx(self)

    def write_lock(self):
        return _WriteLockCtx(self)


class _ReadLockCtx:
    def __init__(self, rw: ReadWriteLock):
        self._rw = rw

    def __enter__(self):
        self._rw.acquire_read()

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._rw.release_read()


class _WriteLockCtx:
    def __init__(self, rw: ReadWriteLock):
        self._rw = rw

    def __enter__(self):
        self._rw.acquire_write()

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._rw.release_write()
