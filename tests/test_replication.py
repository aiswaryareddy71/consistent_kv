"""
test_replication.py

Spins up a real 5-node cluster in-process (real TCP sockets, real
ThreadPoolExecutor per node) and verifies:

1. A write lands on its primary AND gets replicated to the other
   replication_factor-1 nodes in its preference list.
2. If the primary node is killed outright, the client (which falls back
   through the preference list) can still read the value from a replica.
3. Writes to different keys land on different physical nodes (consistent
   hashing actually distributing data, not just always hitting node 1).
"""

import sys
import os
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from consistent_hash import HashRing
from store import make_store
from server import NodeServer
from client import KVClient

BASE_PORT = 9401
REPLICATION_FACTOR = 3
_port_counter = [BASE_PORT]


def _next_base_port(n):
    base = _port_counter[0]
    _port_counter[0] += n + 5
    return base


def build_cluster(n=5, lock_strategy="rwlock"):
    base_port = _next_base_port(n)
    node_ids = [f"node{i}" for i in range(n)]
    cluster_config = {nid: ("127.0.0.1", base_port + i) for i, nid in enumerate(node_ids)}

    servers = {}
    stores = {}
    for nid in node_ids:
        ring = HashRing(nodes=node_ids, virtual_nodes=150)
        store = make_store(lock_strategy)
        peer_addresses = {other: cluster_config[other] for other in node_ids if other != nid}
        host, port = cluster_config[nid]
        server = NodeServer(nid, host, port, store, ring, peer_addresses,
                             replication_factor=REPLICATION_FACTOR, pool_size=4)
        servers[nid] = server
        stores[nid] = store

    for server in servers.values():
        server.start()
    time.sleep(0.2)

    client = KVClient({nid: list(addr) for nid, addr in cluster_config.items()},
                       replication_factor=REPLICATION_FACTOR)
    return servers, stores, client, cluster_config


def teardown_cluster(servers):
    for server in servers.values():
        server.stop()


class TestReplicationDurability(unittest.TestCase):
    def test_write_replicates_and_survives_primary_failure(self):
        servers, stores, client, cluster_config = build_cluster()
        try:
            key, value = "user:42", "alice"
            ring = client.ring
            preference_list = ring.get_preference_list(key, REPLICATION_FACTOR)
            primary = preference_list[0]
            print(f"\n[replication] key '{key}' preference list: {preference_list} (primary={primary})")

            result = client.set(key, value)
            print(f"[replication] write result: {result}")
            self.assertTrue(result["ok"])
            self.assertEqual(result["served_by"], primary)
            self.assertEqual(result["replica_acks"], REPLICATION_FACTOR - 1)

            # Confirm the value actually landed in every replica's local store,
            # not just that the RPCs claimed success.
            for node_id in preference_list:
                self.assertEqual(stores[node_id].get(key), value)
            print(f"[replication] confirmed value present on all {len(preference_list)} replicas' local stores")

            # Now KILL the primary outright (simulate a node crash).
            print(f"[replication] killing primary node: {primary}")
            servers[primary].stop()
            time.sleep(0.2)

            # Client should still be able to read the value -- it falls back
            # to the next node in the preference list.
            read_result = client.get(key)
            print(f"[replication] read after primary failure: {read_result}")
            self.assertTrue(read_result["ok"])
            self.assertEqual(read_result["value"], value)
            self.assertNotEqual(read_result["served_by"], primary)
            print(f"[replication] value successfully served by replica '{read_result['served_by']}' "
                  f"after primary '{primary}' was killed")
        finally:
            teardown_cluster(servers)

    def test_keys_land_on_different_nodes(self):
        servers, stores, client, cluster_config = build_cluster()
        try:
            served_by = set()
            for i in range(30):
                key = f"item-{i}"
                result = client.set(key, f"value-{i}")
                served_by.add(result["served_by"])
            print(f"\n[distribution] 30 distinct keys were primaried across {len(served_by)} "
                  f"distinct nodes out of 5: {served_by}")
            self.assertGreater(len(served_by), 1, "consistent hashing should spread keys across multiple nodes")
        finally:
            teardown_cluster(servers)


if __name__ == "__main__":
    unittest.main(verbosity=2)
