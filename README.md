# Distributed Key-Value Store with Consistent Hashing

Thread-safe, in-memory KV store distributed across nodes via consistent
hashing with virtual nodes, replicated for durability, served by a
fixed-size thread pool per node.

## Project layout

```
consistent_kv/
├── consistent_hash.py    # Hash ring with virtual nodes, pluggable hash function
├── rwlock.py              # Custom reader-writer lock (Python has no built-in one)
├── store.py                 # KV engine, pluggable locking strategy (mutex or rwlock)
├── server.py                  # TCP node server, fixed-size thread pool, replication
├── node.py                      # Process entry point - run one physical node
├── client.py                      # Ring-aware client with replica read fallback
├── cluster.json                     # Example 5-node cluster config
├── tests/
│   ├── test_consistent_hashing.py     # Distribution + minimal-migration proofs
│   └── test_replication.py              # Real node-kill / replica-failover test
└── benchmarks/
    └── benchmark_locks.py                 # Measured Mutex vs RWLock throughput
```

## Requirements

Python 3.10+, no third-party dependencies for the core system.
`pip install pytest` to run the tests.

## Running a 5-node cluster locally

```bash
# 5 separate terminals
python3 node.py --config cluster.json --id nodeA --lock-strategy rwlock
python3 node.py --config cluster.json --id nodeB --lock-strategy rwlock
python3 node.py --config cluster.json --id nodeC --lock-strategy rwlock
python3 node.py --config cluster.json --id nodeD --lock-strategy rwlock
python3 node.py --config cluster.json --id nodeE --lock-strategy rwlock
```

## Using the client

```bash
python3 client.py --config cluster.json set user:42 alice
python3 client.py --config cluster.json get user:42
python3 client.py --config cluster.json delete user:42
python3 client.py --config cluster.json status
```

Try killing one node's process (Ctrl+C) and re-running `get user:42` —
the client falls back to the next node in that key's replica list and
still returns the value.

## Running the tests

```bash
python3 -m pytest tests/test_consistent_hashing.py -v -s
python3 -m pytest tests/test_replication.py -v -s
```

## Running the lock benchmark

```bash
python3 benchmarks/benchmark_locks.py
```

Compares `MutexStore` vs `RWLockStore` throughput across several
read/write mixes with 16 concurrent threads.
