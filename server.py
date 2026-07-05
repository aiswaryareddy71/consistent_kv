"""
server.py

One physical node's TCP server. Concurrency model: a FIXED-SIZE thread pool
(concurrent.futures.ThreadPoolExecutor) handles incoming connections -- this
is the "bounded resource usage" approach the assignment calls for, as an
alternative to raw non-blocking I/O (selectors/asyncio). Trade-off, spelled
out explicitly: a fixed pool caps memory/thread overhead predictably, but if
all N worker threads are busy, connection N+1 waits in the OS accept queue
until one frees up -- there's a hard concurrency ceiling. Non-blocking I/O
(selectors) has no such ceiling on connection count but is harder to reason
about and doesn't parallelize CPU-bound work across cores anyway (the GIL
means true parallelism for our lock-bound work isn't the bottleneck --
I/O-wait is, which is exactly what a thread pool is good at overlapping).

Replication design (deliberately simple, Dynamo-inspired, NOT Raft):
- Every node computes the same preference list for a key (same ring config).
- Whichever node a client's WRITE lands on applies it locally, then
  best-effort forwards it to the other nodes in that key's preference list.
- This is "eventually consistent, best-effort" replication -- NOT the
  strongly-consistent, quorum-committed replication in a Raft system.
  A write can succeed locally even if every replica forward fails (e.g. the
  network is down), so a client could read stale/missing data from a
  different replica shortly after a "successful" write. This is a real,
  named trade-off (availability over strong consistency) and worth stating
  plainly in the design doc rather than glossing over.
"""

import socket
import json
import logging
from concurrent.futures import ThreadPoolExecutor

from consistent_hash import HashRing

logger = logging.getLogger("kvnode")

RECV_TIMEOUT = 1.0


def _send_json(sock: socket.socket, obj: dict):
    sock.sendall((json.dumps(obj) + "\n").encode("utf-8"))


def _recv_json(sock: socket.socket) -> dict:
    buf = b""
    while not buf.endswith(b"\n"):
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("peer closed connection")
        buf += chunk
    return json.loads(buf.decode("utf-8"))


class NodeServer:
    def __init__(self, node_id: str, host: str, port: int, store,
                 ring: HashRing, peer_addresses: dict[str, tuple[str, int]],
                 replication_factor: int = 3, pool_size: int = 8):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.store = store
        self.ring = ring
        self.peer_addresses = peer_addresses  # node_id -> (host, port), excludes self
        self.replication_factor = replication_factor
        self.pool = ThreadPoolExecutor(max_workers=pool_size, thread_name_prefix=f"{node_id}-worker")
        self._sock = None
        self._stop = False

    def start(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, self.port))
        self._sock.listen(32)
        import threading
        threading.Thread(target=self._accept_loop, daemon=True).start()
        logger.info(f"[{self.node_id}] listening on {self.host}:{self.port} "
                    f"(pool_size={self.pool._max_workers})")

    def stop(self):
        self._stop = True
        try:
            self._sock.close()
        except OSError:
            pass
        self.pool.shutdown(wait=False)

    def _accept_loop(self):
        while not self._stop:
            try:
                conn, _addr = self._sock.accept()
            except OSError:
                break
            if self._stop:
                conn.close()
                break
            # Handing off to the fixed pool is the key line: if all workers
            # are busy, this connection's handling is simply queued by the
            # executor rather than spawning an unbounded new thread.
            try:
                self.pool.submit(self._handle_conn, conn)
            except RuntimeError:
                conn.close()  # pool was shut down concurrently with this accept

    def _handle_conn(self, conn: socket.socket):
        try:
            conn.settimeout(5.0)
            request = _recv_json(conn)
            response = self._dispatch(request)
            _send_json(conn, response)
        except Exception as e:
            logger.debug(f"[{self.node_id}] connection error: {e}")
        finally:
            conn.close()

    def _dispatch(self, request: dict) -> dict:
        msg_type = request.get("type")
        if msg_type == "client_set":
            return self._handle_client_set(request["key"], request["value"])
        elif msg_type == "client_get":
            value = self.store.get(request["key"])
            return {"ok": True, "value": value, "served_by": self.node_id}
        elif msg_type == "client_delete":
            return self._handle_client_delete(request["key"])
        elif msg_type == "replicate_set":
            self.store.set(request["key"], request["value"])
            return {"ok": True}
        elif msg_type == "replicate_delete":
            self.store.delete(request["key"])
            return {"ok": True}
        elif msg_type == "status":
            return {
                "node_id": self.node_id,
                "keys_held": len(self.store.snapshot()),
            }
        return {"ok": False, "message": f"unknown type {msg_type}"}

    def _handle_client_set(self, key: str, value: str) -> dict:
        self.store.set(key, value)
        replica_acks = self._replicate(key, {"type": "replicate_set", "key": key, "value": value})
        return {"ok": True, "served_by": self.node_id, "replica_acks": replica_acks,
                "replication_factor": self.replication_factor}

    def _handle_client_delete(self, key: str) -> dict:
        self.store.delete(key)
        replica_acks = self._replicate(key, {"type": "replicate_delete", "key": key})
        return {"ok": True, "served_by": self.node_id, "replica_acks": replica_acks}

    def _replicate(self, key: str, payload: dict) -> int:
        """Best-effort synchronous replication to the OTHER nodes in this
        key's preference list. Returns how many replicas acknowledged.
        A failed replica forward does NOT fail the client write -- see the
        module docstring for why that's a deliberate availability/consistency
        trade-off, not an oversight."""
        preference_list = self.ring.get_preference_list(key, self.replication_factor)
        replica_ids = [nid for nid in preference_list if nid != self.node_id]
        acks = 0
        for replica_id in replica_ids:
            addr = self.peer_addresses.get(replica_id)
            if addr is None:
                continue
            try:
                with socket.create_connection(addr, timeout=RECV_TIMEOUT) as sock:
                    sock.settimeout(RECV_TIMEOUT)
                    _send_json(sock, payload)
                    reply = _recv_json(sock)
                    if reply.get("ok"):
                        acks += 1
            except (OSError, socket.timeout, ConnectionError):
                continue  # replica unreachable -- write still succeeds locally
        return acks
