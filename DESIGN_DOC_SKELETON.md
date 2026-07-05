# Design Doc / Test Report — notes to fill in yourself

Don't polish this into formal prose before submitting. Short, plain
sentences. Write it like you're explaining it to a friend, not presenting
it to a committee. Actual test numbers are pasted in below where useful —
everything else is on you.

## Approach

- What order did you build the pieces in, and why that order?
- What was the hardest piece to get right? What did you get wrong on the
  first try?

## How the hash ring works (explain like you'd explain it out loud)

- Why does plain `hash(key) % N` break when you add a node?
- What problem do virtual nodes actually solve? (run
  `test_few_virtual_nodes_gives_worse_distribution` yourself if you want
  to see the numbers again)
- Real number from your own run: adding a 5th node to a 4-node ring moved
  ___% of keys. Naive modulo hashing moved ___% of keys. What does that
  difference tell you?

## Replication

- Describe in your own words what happens between a client calling `set()`
  and the value being durable on 3 nodes.
- This replication is "best-effort" — a write can succeed even if every
  replica-forward fails. Is that a bug or a design choice? Why?
- What did you actually see happen when you killed the primary node
  yourself? (real run output is below if you want to reference specific
  numbers, but describe it in your own words)

## Locking strategy — the actual trade-off analysis

- Before running the benchmark, what did you expect: Mutex faster, or
  RWLock faster? Why?
- What did the benchmark actually show? (numbers below)
- Why do you think it came out that way? (hint: think about what the GIL
  does, and how cheap a dict get/set actually is compared to the overhead
  of the RWLock's condition variable bookkeeping)
- Where do you think a RWLock WOULD win? (what kind of workload would need
  to change for the theoretical advantage to show up?)

## What you'd do differently / next

- Given more time, what's the first thing you'd add or fix?
- What's a limitation of this system you'd flag to someone using it in
  production?

---

## Raw data (yours — from your own runs; re-run any of these yourself)

### Consistent hashing / migration
```
[distribution] key counts per node (150 vnodes): {'E': 1793, 'B': 2233, 'C': 1976, 'A': 2205, 'D': 1793}
[migration] adding a 5th node to a 4-node ring: 1793/10000 keys moved (17.9%)
[naive modulo] adding a 5th node with hash(key) % N: 7975/10000 keys moved (79.8%)
[hash comparison] MD5 stddev=191.1, FNV-1a stddev=1029.6
```

### Replication / node failure
```
[replication] key 'user:42' preference list: ['node4', 'node0', 'node2'] (primary=node4)
[replication] write result: {'ok': True, 'served_by': 'node4', 'replica_acks': 2, 'replication_factor': 3}
[replication] killing primary node: node4
[replication] read after primary failure: {'ok': True, 'value': 'alice', 'served_by': 'node0'}
```

### Lock benchmark (16 threads x 2000 ops, 100 keys)
```
read_ratio   MutexStore (s)   RWLockStore (s)   RWLock speedup
0.0          0.0197           0.0462            0.43x
0.5          0.0171           0.0468            0.37x
0.9          0.0175           0.0459            0.38x
0.99         0.0172           0.0457            0.38x
1.0          0.0170           0.0442            0.38x
```
(Mutex was consistently ~2.5x FASTER than the custom RWLock in this
workload — reproduced across multiple runs.)
