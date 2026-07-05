"""
store.py

The actual data store for one physical node. Locking strategy is pluggable
so the exact same store logic can be benchmarked under a plain Mutex vs a
ReadWriteLock (see benchmarks/benchmark_locks.py) -- this is what lets us
give a real, measured answer to "what are the trade-offs" instead of a
hand-wavy one.
"""

import threading
from rwlock import ReadWriteLock


class MutexStore:
    """Baseline: a single threading.Lock guards ALL access, reads included.
    Simple and always correct, but reads block each other unnecessarily --
    two GETs can never run concurrently even though neither modifies data."""

    def __init__(self):
        self._data: dict[str, str] = {}
        self._lock = threading.Lock()

    def get(self, key: str):
        with self._lock:
            return self._data.get(key)

    def set(self, key: str, value: str):
        with self._lock:
            self._data[key] = value

    def delete(self, key: str):
        with self._lock:
            self._data.pop(key, None)

    def snapshot(self) -> dict:
        with self._lock:
            return dict(self._data)


class RWLockStore:
    """Uses the custom ReadWriteLock: concurrent GETs run in parallel;
    only SET/DELETE need exclusive access. Should outperform MutexStore
    specifically under read-heavy workloads -- see the benchmark for
    actual numbers, since 'should' is a hypothesis, not a result."""

    def __init__(self):
        self._data: dict[str, str] = {}
        self._lock = ReadWriteLock()

    def get(self, key: str):
        with self._lock.read_lock():
            return self._data.get(key)

    def set(self, key: str, value: str):
        with self._lock.write_lock():
            self._data[key] = value

    def delete(self, key: str):
        with self._lock.write_lock():
            self._data.pop(key, None)

    def snapshot(self) -> dict:
        with self._lock.read_lock():
            return dict(self._data)


def make_store(strategy: str = "rwlock"):
    if strategy == "mutex":
        return MutexStore()
    elif strategy == "rwlock":
        return RWLockStore()
    raise ValueError(f"unknown locking strategy: {strategy}")
