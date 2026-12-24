"""Replicated key-value store with quorum reads/writes (in-process nodes).

Run:  python3 app.py            # PORT env var, default 8006
Test: python3 -m unittest

N replica nodes live in this one process (a simulation — no real networking).
A write must be acknowledged by W nodes, a read must hear from R nodes, and
W + R > N, so every quorum read overlaps the last quorum write and therefore
sees the newest acknowledged version. Deletes are versioned tombstones, stale
replicas are fixed by read repair, and anti-entropy sync reconciles the rest.
"""
import json
import os
import re
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

KEY_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
MAX_VALUE = 4096  # characters


class QuorumError(Exception):
    """Too few replicas reachable to satisfy W (write) or R (read)."""


class UnknownNode(Exception):
    pass


@dataclass(frozen=True)
class Entry:
    value: str | None          # None iff tombstone
    counter: int               # lamport-style monotonic counter
    writer: str                # tiebreak when counters are equal
    tombstone: bool = False

    @property
    def version(self):
        return (self.counter, self.writer)  # tuple compare = version order


class Node:
    """One replica. Applies an entry only if it is newer than what it holds,
    so a delayed older write can never overwrite a newer one."""

    def __init__(self, node_id):
        self.id = node_id
        self.up = True
        self._data = {}  # key -> Entry
        self._lock = threading.Lock()

    def apply(self, key, entry):
        with self._lock:
            current = self._data.get(key)
            if current is None or entry.version > current.version:
                self._data[key] = entry
                return True
            return False

    def get(self, key):
        with self._lock:
            return self._data.get(key)

    def snapshot(self):
        with self._lock:
            return dict(self._data)


class Cluster:
    def __init__(self, n=3, w=2, r=2, writer_id="coordinator-1"):
        if not (1 <= w <= n and 1 <= r <= n):
            raise ValueError("quorums must satisfy 1 <= W,R <= N")
        if w + r <= n:
            raise ValueError("W + R must exceed N, or reads can miss writes")
        self.n, self.w, self.r = n, w, r
        self.writer_id = writer_id
        self.nodes = [Node(f"node-{i + 1}") for i in range(n)]
        self._counter = 0
        self._lock = threading.Lock()  # guards the version counter only
        self.stats = {"writes": 0, "reads": 0, "read_repairs": 0, "syncs": 0}

    # -- helpers --------------------------------------------------------
    @staticmethod
    def _check_key(key):
        if not isinstance(key, str) or not KEY_RE.match(key):
            raise ValueError("key must match [A-Za-z0-9._-]{1,128}")

    def _node(self, node_id):
        wanted = f"node-{node_id}" if str(node_id).isdigit() else str(node_id)
        for node in self.nodes:
            if node.id == wanted:
                return node
        raise UnknownNode(f"unknown node '{node_id}'")

    def _next_version(self):
        with self._lock:
            self._counter += 1
            return self._counter

    # -- quorum write (put and delete share this path) ------------------
    def _write(self, key, value, tombstone):
        self._check_key(key)
        up = [node for node in self.nodes if node.up]
        if len(up) < self.w:  # fail cleanly before applying anywhere
            raise QuorumError(
                f"write quorum unreachable: {len(up)}/{self.n} up, need W={self.w}")
        entry = Entry(value, self._next_version(), self.writer_id, tombstone)
        acks = 0
        for node in up:
            node.apply(key, entry)  # a newer concurrent entry also counts:
            acks += 1               # this write is then already superseded
        if acks < self.w:  # a node died mid-fan-out; partial write remains
            raise QuorumError(f"only {acks} acks, need W={self.w}")
        with self._lock:
            self.stats["writes"] += 1
        return {"key": key, "version": list(entry.version), "acks": acks}

    def put(self, key, value):
        if not isinstance(value, str) or len(value) > MAX_VALUE:
            raise ValueError(f"value must be a string of at most {MAX_VALUE} characters")
        return {**self._write(key, value, tombstone=False), "value": value}

    def delete(self, key):
        # A delete is a versioned tombstone write, never a removal — otherwise
        # a stale replica rejoining later would resurrect the old value.
        return {**self._write(key, None, tombstone=True), "deleted": True}

    # -- quorum read with read repair -----------------------------------
    def get(self, key):
        """Return {key, value, version} or None if absent/tombstoned.

        Contacts every reachable replica, requires R responses, returns the
        newest version, and pushes that version back to any stale responder
        (read repair) before answering."""
        self._check_key(key)
        up = [node for node in self.nodes if node.up]
        if len(up) < self.r:
            raise QuorumError(
                f"read quorum unreachable: {len(up)}/{self.n} up, need R={self.r}")
        responses = [(node, node.get(key)) for node in up]
        entries = [e for _, e in responses if e is not None]
        with self._lock:
            self.stats["reads"] += 1
        if not entries:
            return None
        newest = max(entries, key=lambda e: e.version)
        repairs = 0
        for node, entry in responses:
            if entry is None or entry.version < newest.version:
                if node.apply(key, newest):
                    repairs += 1
        with self._lock:
            self.stats["read_repairs"] += repairs
        if newest.tombstone:
            return None
        return {"key": key, "value": newest.value,
                "version": list(newest.version)}

    # -- failure simulation and anti-entropy ----------------------------
    def kill(self, node_id):
        node = self._node(node_id)
        node.up = False
        return {"id": node.id, "up": False}

    def revive(self, node_id):
        node = self._node(node_id)
        node.up = True  # rejoins stale; read repair / sync catch it up
        return {"id": node.id, "up": True}

    def sync(self):
        """Anti-entropy: for every key, push the newest version held by any
        reachable replica to every reachable replica that is stale/missing."""
        up = [node for node in self.nodes if node.up]
        newest = {}
        for node in up:
            for key, entry in node.snapshot().items():
                if key not in newest or entry.version > newest[key].version:
                    newest[key] = entry
        repaired = 0
        for node in up:
            for key, entry in newest.items():
                if node.apply(key, entry):
                    repaired += 1
        with self._lock:
            self.stats["syncs"] += 1
        return {"keys": len(newest), "repaired_entries": repaired,
                "nodes_synced": [node.id for node in up]}

    def status(self):
        nodes = []
        for node in self.nodes:
            data = node.snapshot()
            nodes.append({
                "id": node.id, "up": node.up,
                "keys": sum(1 for e in data.values() if not e.tombstone),
                "tombstones": sum(1 for e in data.values() if e.tombstone),
                "entries": {k: {"value": e.value, "version": list(e.version),
                                "tombstone": e.tombstone}
                            for k, e in sorted(data.items())},
            })
        return {"n": self.n, "w": self.w, "r": self.r,
                "nodes": nodes, "stats": dict(self.stats)}


def make_handler(cluster):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self):
            length = int(self.headers.get("Content-Length", 0))
            if length <= 0 or length > 16384:
                raise ValueError("body must be JSON, at most 16384 bytes")
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict):
                raise ValueError("body must be a JSON object")
            return payload

        def _kv_key(self, path):
            return unquote(path[len("/kv/"):]) if path.startswith("/kv/") else None

        def do_GET(self):
            path = urlparse(self.path).path
            try:
                if path == "/health":
                    return self._send(200, {"status": "ok"})
                if path == "/cluster":
                    return self._send(200, cluster.status())
                key = self._kv_key(path)
                if key is not None:
                    result = cluster.get(key)
                    if result is None:
                        return self._send(404, {"error": "key not found"})
                    return self._send(200, result)
            except QuorumError as exc:
                return self._send(503, {"error": str(exc)})
            except ValueError as exc:
                return self._send(400, {"error": str(exc)})
            return self._send(404, {"error": "not found"})

        def do_PUT(self):
            key = self._kv_key(urlparse(self.path).path)
            if key is None:
                return self._send(404, {"error": "not found"})
            try:
                return self._send(200, cluster.put(key, self._body().get("value")))
            except QuorumError as exc:
                return self._send(503, {"error": str(exc)})
            except (ValueError, json.JSONDecodeError) as exc:
                return self._send(400, {"error": str(exc)})

        def do_DELETE(self):
            key = self._kv_key(urlparse(self.path).path)
            if key is None:
                return self._send(404, {"error": "not found"})
            try:
                return self._send(200, cluster.delete(key))
            except QuorumError as exc:
                return self._send(503, {"error": str(exc)})
            except ValueError as exc:
                return self._send(400, {"error": str(exc)})

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                if path == "/cluster/sync":
                    return self._send(200, cluster.sync())
                match = re.fullmatch(r"/cluster/nodes/([^/]+)/(kill|revive)", path)
                if match:
                    action = cluster.kill if match.group(2) == "kill" else cluster.revive
                    return self._send(200, action(unquote(match.group(1))))
            except UnknownNode as exc:
                return self._send(404, {"error": str(exc)})
            return self._send(404, {"error": "not found"})

    return Handler


def make_server(port, cluster=None):
    return ThreadingHTTPServer(("127.0.0.1", port),
                               make_handler(cluster or Cluster()))


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8006"))
    cluster = Cluster(n=int(os.environ.get("REPLICAS", "3")),
                      w=int(os.environ.get("WRITE_QUORUM", "2")),
                      r=int(os.environ.get("READ_QUORUM", "2")))
    print(f"replicated-kv listening on http://127.0.0.1:{port} "
          f"(N={cluster.n} W={cluster.w} R={cluster.r})")
    make_server(port, cluster).serve_forever()
