import json
import threading
import unittest
import urllib.error
import urllib.request

from app import Cluster, Entry, QuorumError, UnknownNode, make_server


class ClusterTests(unittest.TestCase):
    def setUp(self):
        self.c = Cluster(n=3, w=2, r=2)

    def node_entry(self, index, key):
        return self.c.nodes[index].get(key)

    def test_put_get_roundtrip(self):
        result = self.c.put("user:1".replace(":", "-"), "hello")
        self.assertEqual(result["acks"], 3)
        got = self.c.get("user-1")
        self.assertEqual(got["value"], "hello")
        self.assertEqual(got["version"], result["version"])
        self.assertIsNone(self.c.get("missing"))

    def test_write_succeeds_with_one_node_down(self):
        self.c.kill("node-3")
        result = self.c.put("k", "v1")  # W=2 still reachable
        self.assertEqual(result["acks"], 2)
        self.assertEqual(self.c.get("k")["value"], "v1")

    def test_write_and_read_fail_when_quorum_unreachable(self):
        self.c.put("k", "v1")
        self.c.kill("node-2")
        self.c.kill("node-3")  # only 1 of 3 up, W=R=2
        with self.assertRaises(QuorumError):
            self.c.put("k", "v2")
        with self.assertRaises(QuorumError):
            self.c.get("k")
        with self.assertRaises(QuorumError):
            self.c.delete("k")
        # The failed write was not applied anywhere.
        self.assertEqual(self.node_entry(0, "k").value, "v1")

    def test_read_returns_newest_even_if_one_replica_stale(self):
        self.c.put("k", "old")
        self.c.kill("node-3")
        self.c.put("k", "new")       # node-3 misses this write
        self.c.revive("node-3")      # rejoins stale
        self.assertEqual(self.node_entry(2, "k").value, "old")
        self.assertEqual(self.c.get("k")["value"], "new")  # W+R>N overlap

    def test_read_repair_fixes_stale_replica(self):
        self.c.put("k", "old")
        self.c.kill("node-3")
        newest = self.c.put("k", "new")
        self.c.revive("node-3")
        self.c.get("k")  # quorum read must push the newest version to node-3
        repaired = self.node_entry(2, "k")
        self.assertEqual(repaired.value, "new")
        self.assertEqual(list(repaired.version), newest["version"])
        self.assertEqual(self.c.stats["read_repairs"], 1)

    def test_tombstone_not_resurrected_by_stale_replica(self):
        self.c.put("k", "v1")
        self.c.kill("node-3")
        self.c.delete("k")           # tombstone on node-1, node-2
        self.c.revive("node-3")      # still holds live v1
        self.c.sync()
        self.assertIsNone(self.c.get("k"))
        for i in range(3):
            self.assertTrue(self.node_entry(i, "k").tombstone)

    def test_anti_entropy_sync_converges_diverged_replicas(self):
        self.c.kill("node-3")
        self.c.put("a", "1")         # node-3 misses a
        self.c.revive("node-3")
        self.c.kill("node-1")
        self.c.put("b", "2")         # node-1 misses b
        self.c.revive("node-1")
        result = self.c.sync()
        self.assertEqual(result["keys"], 2)
        self.assertEqual(result["repaired_entries"], 2)
        snapshots = [n.snapshot() for n in self.c.nodes]
        self.assertEqual(snapshots[0], snapshots[1])
        self.assertEqual(snapshots[1], snapshots[2])

    def test_concurrent_writes_same_key_converge(self):
        values = [f"v{i}" for i in range(20)]
        threads = [threading.Thread(target=self.c.put, args=("hot", v))
                   for v in values]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.c.sync()
        entries = [self.node_entry(i, "hot") for i in range(3)]
        self.assertEqual(entries[0], entries[1])
        self.assertEqual(entries[1], entries[2])
        self.assertIn(entries[0].value, values)
        self.assertEqual(entries[0].counter, 20)  # highest version wins

    def test_versions_are_monotonic(self):
        v1 = self.c.put("k", "a")["version"]
        v2 = self.c.put("k", "b")["version"]
        v3 = self.c.delete("k")["version"]
        self.assertLess(v1[0], v2[0])
        self.assertLess(v2[0], v3[0])

    def test_writer_id_breaks_version_ties(self):
        # Same counter from two writers: higher writer id wins everywhere.
        self.c.nodes[0].apply("k", Entry("from-a", 5, "writer-a"))
        self.c.nodes[1].apply("k", Entry("from-b", 5, "writer-b"))
        self.c.sync()
        for i in range(3):
            self.assertEqual(self.node_entry(i, "k").value, "from-b")

    def test_validation_errors(self):
        for bad_key in ["", "has space", "slash/key", "x" * 129, None]:
            with self.assertRaises(ValueError):
                self.c.put(bad_key, "v")
        with self.assertRaises(ValueError):
            self.c.put("k", "x" * 4097)
        with self.assertRaises(ValueError):
            self.c.put("k", 42)
        with self.assertRaises(UnknownNode):
            self.c.kill("node-99")
        with self.assertRaises(ValueError):  # W+R must exceed N
            Cluster(n=3, w=1, r=1)


class HttpTests(unittest.TestCase):
    def setUp(self):
        self.server = make_server(0, Cluster())
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def call(self, method, path, body=None):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def test_http_flow_kill_and_quorum_failure(self):
        self.assertEqual(self.call("GET", "/health")[1], {"status": "ok"})
        status, _ = self.call("PUT", "/kv/greeting", {"value": "hi"})
        self.assertEqual(status, 200)
        self.assertEqual(self.call("GET", "/kv/greeting")[1]["value"], "hi")
        self.assertEqual(self.call("GET", "/kv/nope")[0], 404)
        self.assertEqual(self.call("PUT", "/kv/bad%20key", {"value": "x"})[0], 400)
        self.assertEqual(
            self.call("POST", "/cluster/nodes/node-99/kill")[0], 404)
        self.call("POST", "/cluster/nodes/node-3/kill")
        self.assertEqual(
            self.call("PUT", "/kv/greeting", {"value": "yo"})[0], 200)
        self.call("POST", "/cluster/nodes/2/kill")  # numeric id also works
        self.assertEqual(
            self.call("PUT", "/kv/greeting", {"value": "no"})[0], 503)
        self.call("POST", "/cluster/nodes/node-2/revive")
        self.call("POST", "/cluster/nodes/node-3/revive")
        status, synced = self.call("POST", "/cluster/sync")
        self.assertEqual(status, 200)
        self.assertGreaterEqual(synced["repaired_entries"], 1)
        _, cluster = self.call("GET", "/cluster")
        self.assertEqual((cluster["n"], cluster["w"], cluster["r"]), (3, 2, 2))
        self.assertTrue(all(n["up"] for n in cluster["nodes"]))
        self.assertEqual(self.call("DELETE", "/kv/greeting")[0], 200)
        self.assertEqual(self.call("GET", "/kv/greeting")[0], 404)


if __name__ == "__main__":
    unittest.main()
