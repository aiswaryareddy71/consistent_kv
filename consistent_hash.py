"""
consistent_hash.py

A consistent-hashing ring for distributing keys across a dynamic set of
physical nodes, using virtual nodes to smooth out distribution.

Why consistent hashing at all: plain `hash(key) % N` reshuffles almost every
key whenever N changes (adding or removing one node). Consistent hashing
places nodes AND keys on the same circular hash space (0 .. 2^m - 1); a key
belongs to whichever node's point is the first one clockwise from it. Adding
or removing a node only touches the keys in the arc between it and its
neighbors -- everything else on the ring is undisturbed.

Why virtual nodes: with only a few physical nodes on the ring, the arcs
between them can be wildly uneven (imagine 3 random points on a circle --
the gaps are rarely equal). Giving each physical node many pseudo-random
points (virtual nodes) averages this out, because now each physical node
"owns" many small, scattered arcs instead of one big one.
"""

import bisect
import hashlib


def hash_md5(key: str) -> int:
    """Default hash function. MD5 is not cryptographically used here for
    security -- it's used purely because it produces a well-distributed
    128-bit integer, which is exactly what a hash ring wants."""
    return int(hashlib.md5(key.encode("utf-8")).hexdigest(), 16)


def hash_fnv1a(key: str) -> int:
    """Alternative hash function (FNV-1a, 64-bit). Much cheaper to compute
    than MD5 (no cryptographic mixing rounds), at the cost of weaker
    avalanche behavior -- see benchmarks/hash_distribution.py for a
    measured comparison of how evenly each spreads keys across nodes."""
    h = 0xcbf29ce484222325
    for byte in key.encode("utf-8"):
        h ^= byte
        h = (h * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    return h


class HashRing:
    def __init__(self, nodes: list[str] = None, virtual_nodes: int = 150, hash_fn=hash_md5):
        """
        nodes:         initial list of physical node ids
        virtual_nodes: how many ring points each physical node gets.
                       Higher = more even distribution, more memory/CPU
                       for ring lookups. 100-200 is a common real-world value
                       (this is roughly what Cassandra/DynamoDB-style systems use).
        hash_fn:       the hash function used to place points on the ring
        """
        self.virtual_nodes = virtual_nodes
        self.hash_fn = hash_fn
        self._ring: dict[int, str] = {}       # ring position -> physical node id
        self._sorted_positions: list[int] = []  # kept sorted for bisect lookups
        self._nodes: set[str] = set()

        for node in (nodes or []):
            self.add_node(node)

    def _vnode_key(self, node: str, replica_index: int) -> str:
        return f"{node}#vnode{replica_index}"

    def add_node(self, node: str):
        if node in self._nodes:
            return
        self._nodes.add(node)
        for i in range(self.virtual_nodes):
            pos = self.hash_fn(self._vnode_key(node, i))
            self._ring[pos] = node
            bisect.insort(self._sorted_positions, pos)

    def remove_node(self, node: str):
        if node not in self._nodes:
            return
        self._nodes.discard(node)
        for i in range(self.virtual_nodes):
            pos = self.hash_fn(self._vnode_key(node, i))
            if pos in self._ring:
                del self._ring[pos]
                idx = bisect.bisect_left(self._sorted_positions, pos)
                if idx < len(self._sorted_positions) and self._sorted_positions[idx] == pos:
                    self._sorted_positions.pop(idx)

    def get_node(self, key: str) -> str:
        """Returns the physical node id that owns `key` -- the first node
        clockwise from the key's position on the ring."""
        if not self._sorted_positions:
            raise RuntimeError("hash ring is empty -- no nodes added")
        pos = self.hash_fn(key)
        idx = bisect.bisect(self._sorted_positions, pos)
        if idx == len(self._sorted_positions):
            idx = 0  # wrap around the ring
        return self._ring[self._sorted_positions[idx]]

    def get_preference_list(self, key: str, count: int) -> list[str]:
        """Returns up to `count` DISTINCT physical nodes for a key, in ring
        order -- used for replication (primary = index 0, replicas = rest).
        Walking clockwise and de-duplicating physical nodes (since each
        physical node occupies many virtual points) gives the standard
        'preference list' used by systems like Dynamo/Cassandra."""
        if not self._sorted_positions:
            raise RuntimeError("hash ring is empty -- no nodes added")
        pos = self.hash_fn(key)
        start_idx = bisect.bisect(self._sorted_positions, pos)
        n = len(self._sorted_positions)
        seen: list[str] = []
        for offset in range(n):
            idx = (start_idx + offset) % n
            node = self._ring[self._sorted_positions[idx]]
            if node not in seen:
                seen.append(node)
            if len(seen) >= count or len(seen) >= len(self._nodes):
                break
        return seen

    @property
    def nodes(self) -> list[str]:
        return sorted(self._nodes)
