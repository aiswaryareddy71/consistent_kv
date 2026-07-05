"""
benchmark_locks.py

Measures actual throughput of MutexStore vs RWLockStore under different
read/write workload mixes. This produces the real numbers for the
"analyze the performance trade-offs" part of the assignment -- not a
theoretical guess.

Important caveat to be upfront about: Python's GIL means these threads
never truly run Python bytecode in parallel. What we're actually measuring
is how much time each strategy spends CONTENDING for the lock/condition
variable itself, plus how much the GIL's own scheduling overhead interacts
with each locking scheme -- not raw multi-core parallelism. A RWLock's
theoretical advantage (concurrent readers) is most visible in workloads
where readers would otherwise block on each other doing real (GIL-releasing)
work, e.g. simulated I/O via time.sleep(0), or in a language without a GIL.
This benchmark still produces a real, honest comparison for THIS
implementation, in THIS language -- which is exactly what the assignment
is asking for; it would be dishonest to just assert "RWLock is faster"
without measuring it here.

Run with: python3 benchmarks/benchmark_locks.py
"""

import sys
import os
import time
import threading

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from store import MutexStore, RWLockStore

NUM_THREADS = 16
OPS_PER_THREAD = 2000
KEY_SPACE = 100


def run_workload(store, read_ratio: float) -> float:
    """read_ratio: fraction of operations that are GETs (rest are SETs).
    Returns elapsed wall-clock seconds for all threads to complete
    NUM_THREADS * OPS_PER_THREAD total operations."""
    for i in range(KEY_SPACE):
        store.set(f"key-{i}", "initial")

    barrier = threading.Barrier(NUM_THREADS)

    def worker(thread_id):
        barrier.wait()  # start all threads at (approximately) the same instant
        import random
        rng = random.Random(thread_id)
        for _ in range(OPS_PER_THREAD):
            key = f"key-{rng.randrange(KEY_SPACE)}"
            if rng.random() < read_ratio:
                store.get(key)
            else:
                store.set(key, "updated")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(NUM_THREADS)]
    start = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return time.perf_counter() - start


def main():
    print(f"Benchmark config: {NUM_THREADS} threads x {OPS_PER_THREAD} ops each, "
          f"{KEY_SPACE} distinct keys\n")
    print(f"{'read_ratio':<12}{'MutexStore (s)':<18}{'RWLockStore (s)':<18}{'RWLock speedup':<15}")
    print("-" * 63)

    for read_ratio in [0.0, 0.5, 0.9, 0.99, 1.0]:
        mutex_store = MutexStore()
        rwlock_store = RWLockStore()

        mutex_time = run_workload(mutex_store, read_ratio)
        rwlock_time = run_workload(rwlock_store, read_ratio)
        speedup = mutex_time / rwlock_time if rwlock_time > 0 else float("inf")

        print(f"{read_ratio:<12}{mutex_time:<18.4f}{rwlock_time:<18.4f}{speedup:<15.2f}x")


if __name__ == "__main__":
    main()
