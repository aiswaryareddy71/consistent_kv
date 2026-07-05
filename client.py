"""
client.py

A client that computes the SAME consistent-hash ring as the servers (from
the same cluster config), so it can go directly to the right node for a
key instead of asking around. For reads, it falls back through the rest
of the key's replica list if the first node is unreachable -- this is what
lets a node be killed outright and the data still be readable.

Usage:
    python3 client.py --config cluster.json --replication-factor 3 set foo bar
    python3 client.py --config cluster.json --replication-factor 3 get foo
    python3 client.py --config cluster.json --replication-factor 3 status
"""

import argparse
import json
import socket

from consistent_hash import HashRing


def _rpc(host, port, payload, timeout=1.0):
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall((json.dumps(payload) + "\n").encode())
        buf = b""
        while not buf.endswith(b"\n"):
            chunk = sock.recv(4096)
            if not chunk:
                raise ConnectionError("peer closed connection before sending a full response")
            buf += chunk
        return json.loads(buf.decode())


class KVClient:
    def __init__(self, cluster: dict[str, list], replication_factor: int = 3, virtual_nodes: int = 150):
        self.cluster = cluster
        self.replication_factor = replication_factor
        self.ring = HashRing(nodes=list(cluster.keys()), virtual_nodes=virtual_nodes)

    def set(self, key: str, value: str) -> dict:
        preference_list = self.ring.get_preference_list(key, self.replication_factor)
        last_error = None
        for node_id in preference_list:
            host, port = self.cluster[node_id]
            try:
                return _rpc(host, port, {"type": "client_set", "key": key, "value": value})
            except (OSError, socket.timeout) as e:
                last_error = str(e)
                continue  # this replica is down, try the next one in the preference list
        raise RuntimeError(f"all {len(preference_list)} replicas for key '{key}' unreachable: {last_error}")

    def get(self, key: str) -> dict:
        preference_list = self.ring.get_preference_list(key, self.replication_factor)
        last_error = None
        for node_id in preference_list:
            host, port = self.cluster[node_id]
            try:
                return _rpc(host, port, {"type": "client_get", "key": key})
            except (OSError, socket.timeout) as e:
                last_error = str(e)
                continue
        raise RuntimeError(f"all {len(preference_list)} replicas for key '{key}' unreachable: {last_error}")

    def delete(self, key: str) -> dict:
        preference_list = self.ring.get_preference_list(key, self.replication_factor)
        last_error = None
        for node_id in preference_list:
            host, port = self.cluster[node_id]
            try:
                return _rpc(host, port, {"type": "client_delete", "key": key})
            except (OSError, socket.timeout) as e:
                last_error = str(e)
                continue
        raise RuntimeError(f"all {len(preference_list)} replicas for key '{key}' unreachable: {last_error}")

    def status(self) -> dict:
        results = {}
        for node_id, (host, port) in self.cluster.items():
            try:
                results[node_id] = _rpc(host, port, {"type": "status"})
            except (OSError, socket.timeout) as e:
                results[node_id] = {"unreachable": str(e)}
        return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--replication-factor", type=int, default=3)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_set = sub.add_parser("set")
    p_set.add_argument("key")
    p_set.add_argument("value")

    p_get = sub.add_parser("get")
    p_get.add_argument("key")

    p_del = sub.add_parser("delete")
    p_del.add_argument("key")

    sub.add_parser("status")

    args = parser.parse_args()
    with open(args.config) as f:
        cluster = json.load(f)

    client = KVClient(cluster, replication_factor=args.replication_factor)

    if args.cmd == "set":
        print(client.set(args.key, args.value))
    elif args.cmd == "get":
        print(client.get(args.key))
    elif args.cmd == "delete":
        print(client.delete(args.key))
    elif args.cmd == "status":
        for node_id, result in client.status().items():
            print(f"{node_id}: {result}")


if __name__ == "__main__":
    main()
