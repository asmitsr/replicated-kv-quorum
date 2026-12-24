# 06 — Replicated Key-Value Store (quorum reads/writes)

A key-value store replicated across N nodes where no single node is the
source of truth. A write is acknowledged only after **W** replicas store it;
a read must hear from **R** replicas. With the default **N=3, W=2, R=2**,
W + R > N, so every read quorum overlaps the last write quorum in at least
one node — that overlap is what guarantees a read sees the newest
acknowledged version, even while one node is down or stale.

Python 3 standard library only. The replica nodes are **in-process
simulations** (objects in one Python process, kill/revive via API) — there
is no real networking, consensus protocol, or persistence here. What is
real is the quorum/versioning/repair logic itself.

## Architecture

```
client ──► HTTP API (http.server, threaded) ──► coordinator
                                                   │  version = (counter, writer)
              ┌────────────────────────────────────┼──────────────────┐
              ▼                                    ▼                  ▼
          node-1                               node-2             node-3
        {key: Entry}                         {key: Entry}       {key: Entry}
        up / down                            up / down          up / down

write: fan out to all reachable nodes, succeed at W acks, else 503
read:  collect R+ responses, return newest version, read-repair stale nodes
sync:  anti-entropy — push newest version of every key to every stale node
```

Each `Entry` carries `(value, counter, writer, tombstone)`. A node applies
an entry only if its version `(counter, writer)` is strictly newer than the
one it holds, so delayed older writes can never overwrite newer ones.

## The system-design lesson

- **Quorum intersection.** W + R > N is the whole trick: the read set and
  the last write set must share a node, and that node holds the newest
  version. The tests prove it — kill `node-3`, write, revive it stale, and
  a quorum read still returns the new value.
- **Availability vs consistency is a dial.** W=2/R=2 of 3 tolerates one
  node down for both reads and writes. W=3 would be stricter but any single
  failure blocks writes; W=1/R=1 is fastest but reads can be stale. The
  constructor rejects W + R ≤ N, where the guarantee breaks.
- **Deletes are writes.** A delete stores a versioned **tombstone**, never
  removes the key — otherwise a stale replica rejoining later would
  "resurrect" the deleted value during sync. Tombstones also get
  read-repaired like normal entries.
- **Read repair + anti-entropy.** A quorum read that spots a stale replica
  pushes the newest version to it before answering (counted in
  `stats.read_repairs`). `POST /cluster/sync` is the background-style
  reconciliation that converges every replica after failures.
- **Versioning without wall clocks.** Versions are a lamport-style counter
  with the writer id as tiebreak, compared as a tuple. Concurrent writes to
  the same key converge to the highest version on every replica (tested
  with 20 concurrent writers).

## API

| Method | Path | Description |
|---|---|---|
| `PUT` | `/kv/{key}` | Body `{"value": "..."}` → `200 {"key","value","version","acks"}`; `503` if W unreachable, `400` on invalid key/value |
| `GET` | `/kv/{key}` | `200 {"key","value","version"}`; `404` if absent or deleted; `503` if R unreachable |
| `DELETE` | `/kv/{key}` | Writes a tombstone → `200 {"key","deleted":true,"version","acks"}` |
| `GET` | `/cluster` | N/W/R, per-node up/down, live-key and tombstone counts, every entry's value + version, stats |
| `POST` | `/cluster/nodes/{id}/kill` | Simulate node failure (`node-3` or just `3`); `404` for unknown node |
| `POST` | `/cluster/nodes/{id}/revive` | Bring a node back (stale until repaired/synced) |
| `POST` | `/cluster/sync` | Anti-entropy reconciliation → `{"keys","repaired_entries","nodes_synced"}` |
| `GET` | `/health` | `{"status": "ok"}` |

Keys must match `[A-Za-z0-9._-]{1,128}`; values are strings up to 4096
characters.

```bash
curl -s -X PUT localhost:8006/kv/greeting \
  -H 'Content-Type: application/json' -d '{"value": "hello"}'
# {"key": "greeting", "value": "hello", "version": [1, "coordinator-1"], "acks": 3}

curl -s -X POST localhost:8006/cluster/nodes/node-3/kill
curl -s -X PUT localhost:8006/kv/greeting \
  -H 'Content-Type: application/json' -d '{"value": "still writable"}'
# {"key": "greeting", "value": "still writable", "version": [2, "coordinator-1"], "acks": 2}

curl -s -X POST localhost:8006/cluster/nodes/node-3/revive
curl -s localhost:8006/kv/greeting   # newest value; node-3 read-repaired
curl -s localhost:8006/cluster       # per-node state and versions
curl -s -X DELETE localhost:8006/kv/greeting
```

## Run and test

```bash
python3 app.py                 # PORT env overrides 8006
                               # REPLICAS / WRITE_QUORUM / READ_QUORUM tune N/W/R
python3 -m unittest -v         # 12 tests, no installs needed
```

## Scaling to production (not used here)

The nodes here are objects in one process; a real deployment (Dynamo-style
stores such as Cassandra or Riak) puts each replica on its own machine and
adds what this simulation deliberately omits: consistent hashing to decide
*which* N nodes own a key, gossip/failure detection instead of a kill
endpoint, hinted handoff and Merkle-tree anti-entropy instead of a full
sync, vector clocks to detect truly concurrent writes instead of
last-writer-wins by counter, durable per-node storage (WAL + SSTables)
instead of dicts, and tombstone garbage collection once every replica has
seen a delete. Raft/Paxos systems (etcd, ZooKeeper) take the other branch:
a leader serializes writes through a consensus log for linearizability,
trading write availability during partitions for stronger guarantees than
quorums give. None of networking, hashing, consensus, or disk persistence
are used in this code — the quorum, versioning, tombstone, read-repair, and
anti-entropy logic is the real, tested part.
