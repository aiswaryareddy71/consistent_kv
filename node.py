"""
node.py

Entry point for running ONE physical node as its own process.

Usage:
    python3 node.py --config cluster.json --id nodeA --replication-factor 3 --pool-size 8

cluster.json format:
{
  "nodeA": ["127.0.0.1", 9201],
  "nodeB": ["127.0.0.1", 9202],
  ...
}

Every node builds the identical HashRing from the same config file, so all
nodes (and the client) agree on which physical node owns which key without
needing any runtime coordination.
"""

import argparse
import json
import logging
import time

from consistent_hash import HashRing
from store import make_store
from server import NodeServer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--id", required=True)
    parser.add_argument("--replication-factor", type=int, default=3)
    parser.add_argument("--virtual-nodes", type=int, default=150)
    parser.add_argument("--pool-size", type=int, default=8)
    parser.add_argument("--lock-strategy", default="rwlock", choices=["mutex", "rwlock"])
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    with open(args.config) as f:
        cluster: dict = json.load(f)

    if args.id not in cluster:
        raise SystemExit(f"node id '{args.id}' not in {args.config}")

    host, port = cluster[args.id]
    peer_addresses = {nid: tuple(addr) for nid, addr in cluster.items() if nid != args.id}

    ring = HashRing(nodes=list(cluster.keys()), virtual_nodes=args.virtual_nodes)
    store = make_store(args.lock_strategy)

    server = NodeServer(
        node_id=args.id, host=host, port=port, store=store, ring=ring,
        peer_addresses=peer_addresses, replication_factor=args.replication_factor,
        pool_size=args.pool_size,
    )
    server.start()

    print(f"[{args.id}] up on {host}:{port}, lock_strategy={args.lock_strategy}, "
          f"pool_size={args.pool_size}, replication_factor={args.replication_factor}")
    try:
        while True:
            time.sleep(5)
            print(f"[{args.id}] keys_held={len(store.snapshot())}")
    except KeyboardInterrupt:
        server.stop()


if __name__ == "__main__":
    main()
