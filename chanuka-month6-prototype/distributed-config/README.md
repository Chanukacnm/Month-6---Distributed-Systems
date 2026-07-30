# distributed-config

A fault-tolerant, strongly consistent configuration store built on a from-scratch Raft implementation.

Three nodes, quorum of two: the cluster survives any single node failure with **zero data loss** and **no stale reads**, and it refuses to serve writes when it cannot guarantee that — rather than silently diverging.

- **Zero runtime dependencies.** Node 22 strips TypeScript types natively, so the container has no `npm install` step and no third-party code in the request path.
- **154 automated tests** (110 unit, 44 integration) covering the Raft safety properties, not just the happy path.
- **Measured, not asserted.** Every reliability claim below was produced by [`scripts/chaos.ts`](scripts/chaos.ts) against the running Docker cluster; raw evidence is in [`results/`](results/).

---

## Contents

- [Quick start](#quick-start)
- [Architecture](#architecture)
- [Consistency model](#consistency-model)
- [API](#api)
- [Configuration](#configuration)
- [Testing](#testing)
- [Chaos engineering](#chaos-engineering)
- [Observability](#observability)
- [Design decisions](#design-decisions)
- [Known limitations](#known-limitations)
- [Repository layout](#repository-layout)

---

## Quick start

**Requirements:** Docker (with Compose v2). Node.js ≥ 22.18 only if you want to run the tests or harnesses on the host.

```bash
docker compose up -d --build

# Wait for a leader, then check the cluster
curl -s localhost:8080/status | jq '{leader, nodes, healthy, term}'

# Write (any node accepts it; it is forwarded to the leader internally)
curl -s -XPUT localhost:8080/config/feature/dark-mode \
  -H 'content-type: application/json' -d '{"value":"enabled"}' | jq

# Read from every node — all three return the same value, linearizably
for port in 8081 8082 8083; do curl -s "localhost:$port/config/feature/dark-mode" | jq -c; done

# Kill the leader and watch the cluster elect a new one
LEADER=$(curl -s localhost:8080/status | jq -r .leader)
docker kill "distributed-config-$LEADER"
sleep 3
curl -s localhost:8080/status | jq '{leader, healthy, term}'
curl -s localhost:8080/config/feature/dark-mode | jq   # still there
```

| Endpoint | URL |
|---|---|
| Load balancer (use this) | http://localhost:8080 |
| node-1 / node-2 / node-3 | http://localhost:8081 / :8082 / :8083 |
| Prometheus | http://localhost:9090 |
| Grafana (anonymous viewer) | http://localhost:3000/d/distributed-config |

Verify cluster health at any time:

```bash
node scripts/verify-data.ts        # 10 cross-node consistency checks
node scripts/load.ts --duration 60 # SLO smoke test; exit code is the gate
```

---

## Architecture

```
                        ┌──────────────┐
                        │   Clients    │
                        └──────┬───────┘
                               │ :8080
                        ┌──────▼───────┐
                        │ nginx (lb)   │  round-robin, retries 5xx elsewhere
                        └──────┬───────┘
          ┌────────────────────┼────────────────────┐
   ┌──────▼──────┐      ┌──────▼──────┐      ┌──────▼──────┐
   │   node-1    │      │   node-2    │      │   node-3    │
   │  :8080 api  │◄────►│  :8080 api  │◄────►│  :8080 api  │  leader forwarding
   │  :9080 raft │◄────►│  :9080 raft │◄────►│  :9080 raft │  consensus
   │   LEADER    │      │  follower   │      │  follower   │
   └──────┬──────┘      └──────┬──────┘      └──────┬──────┘
          │ /data              │ /data              │ /data
          │  log.jsonl  meta.json  snapshot.json    │
```

Each node runs two HTTP listeners on **separate ports**:

- **`:8080` client API** — REST, load-balanced, safe to expose to applications.
- **`:9080` Raft RPC** — `RequestVote`, `AppendEntries`, `InstallSnapshot`, `TimeoutNow`. Internal only.

Splitting them is not cosmetic: it means a fault can be injected on the *consensus* path while the client path stays reachable, which is how the chaos suite answers the question "what does a client actually get from a node that has lost the cluster?" A single-port design can only answer "what happens when the whole container disappears".

### Layers

| Layer | Path | Responsibility |
|---|---|---|
| **consensus** | [`node/src/consensus/`](node/src/consensus/) | Raft: election, log replication, commit, snapshots, ReadIndex, leadership transfer |
| **storage** | [`node/src/storage/`](node/src/storage/) | Durable append-only log with group commit, versioned KV state machine, snapshots |
| **replication** | [`node/src/replication/`](node/src/replication/) | Peer RPC transport, per-peer circuit breaker, fault injection, inbound RPC server |
| **api** | [`node/src/api/`](node/src/api/) | REST surface, leader forwarding, consistency-level handling, admin endpoints |
| **resilience** | [`node/src/resilience/`](node/src/resilience/) | Memory-pressure watchdog and graceful degradation |
| **observability** | [`node/src/observability/`](node/src/observability/) | Prometheus registry, structured JSON logging |

### Raft features implemented

Beyond the core protocol, four extensions from Ongaro's dissertation are included because each one prevents a failure mode the chaos suite actually exercises:

| Feature | Paper ref | What it prevents |
|---|---|---|
| Leader election, randomised timeouts | §5.2 | — |
| Log replication with the Log Matching property | §5.3 | Divergent replicas |
| Election restriction + current-term no-op commit | §5.4 | A stale node winning and losing committed data |
| Log compaction with `InstallSnapshot` | §7 | Unbounded log growth; slow recovery of a lagging node |
| **ReadIndex** | §6.4 | Stale linearizable reads, without writing to the log per read |
| **PreVote** | §9.6 | A rejoining node disrupting a healthy leader and inflating terms |
| **CheckQuorum** | §6.2 | A partitioned leader serving reads from state the majority has moved past |
| **Leadership transfer (`TimeoutNow`)** | §3.10 | A full election timeout on every planned restart |

---

## Consistency model

| Operation | Guarantee | Cost |
|---|---|---|
| `PUT` / `DELETE` | **Linearizable.** A `2xx` means the entry is committed on a majority and applied. Survives the loss of any one node (RPO = 0). | `max(fsync, replication RTT)` |
| `GET` (default) | **Linearizable.** Never returns a value older than any write that completed before the read started. | 1 ReadIndex heartbeat round trip |
| `GET ?consistency=stale` | **No staleness bound.** Served from local state, always labelled `"consistency":"stale"` in the response. | Local map lookup |

**How linearizable reads work.** Reads are served only by the leader, using ReadIndex (no log write per read):

1. Reject unless this node is the leader **and** its current term's no-op has committed.
2. Record `readIndex = commitIndex`.
3. Send a heartbeat round and require a **quorum of same-term acknowledgements**.
4. Wait until the state machine has applied `readIndex`, then read.

Step 3 is the important one: a leader that has silently lost the cluster fails the quorum check and returns `503` instead of a stale value. Measured in chaos experiment 3.

**Versioning.** Every key carries a `version` (incremented per write to that key) and the `raft_index` at which it committed. Versions never go backwards, even across delete-and-recreate — tombstones retain the counter.

---

## API

All responses are JSON. Every response carries `X-Config-Node` naming the node that served it.

### Write — `PUT /config/{key}`

```bash
curl -s -XPUT localhost:8080/config/db/pool-size \
  -H 'content-type: application/json' -d '{"value":"25"}'
```

```json
{ "success": true, "leader": "node-1", "key": "db/pool-size",
  "value": "25", "version": 3, "raft_index": 42, "term": 2 }
```

Keys may be hierarchical (`app/feature/flag`), 1–256 characters of `[A-Za-z0-9._-/]`, starting alphanumeric. Values are strings up to 64 KiB. Pass `X-Request-Id` to tag the log entry for auditing.

### Read — `GET /config/{key}`

```bash
curl -s localhost:8080/config/db/pool-size                        # linearizable
curl -s 'localhost:8083/config/db/pool-size?consistency=stale'    # local, may be behind
```

```json
{ "value": "25", "version": 3, "key": "db/pool-size", "raft_index": 42,
  "updated_at": 1785351853516, "consistency": "linearizable",
  "read_index": 42, "node": "node-1" }
```

### List — `GET /config?prefix=db/`

```json
{ "keys": [{ "key": "db/pool-size", "value": "25", "version": 3, "raft_index": 42 }],
  "count": 1, "consistency": "linearizable", "read_index": 42, "node": "node-1" }
```

### Delete — `DELETE /config/{key}`

`200` with `"deleted": true`, or `404` with `"deleted": false` if the key was absent.

### Cluster status — `GET /status`

Answered locally by any node without needing quorum, so it is always available for diagnosis.

```json
{
  "leader": "node-1", "nodes": ["node-1","node-2","node-3"], "healthy": true,
  "node": "node-1", "role": "leader", "term": 2, "voted_for": "node-1",
  "commit_index": 42, "last_applied": 42, "last_log_index": 42,
  "persisted_index": 42, "snapshot_index": 0,
  "quorum_size": 2, "healthy_members": 3, "quorum_available": true,
  "leader_changes": 1, "elections_started": 1,
  "peers": [{ "id": "node-2", "match_index": 42, "lag_entries": 0,
              "last_contact_ms_ago": 98, "reachable": true }],
  "state": { "digest": "821d549f…", "keys": 1, "lastApplied": 42 },
  "degradation": { "level": "normal", "heapRatio": 0.043 },
  "circuit_breakers": { "node-2": { "state": "closed", "trips": 0 } }
}
```

`state.digest` is a SHA-256 over the applied key/value/version triples. Two replicas that have applied the same committed prefix produce the same digest — this is the consistency oracle used by the tests and the chaos harness.

### Force an election — `POST /election/trigger`

```json
{ "new_leader": "node-2", "previous_leader": "node-1", "term": 3, "node": "node-1" }
```

On the leader this performs a graceful transfer; on a follower it campaigns immediately, bypassing pre-vote.

### Health

| Endpoint | Semantics |
|---|---|
| `GET /health` | **Liveness.** `200` whenever the process is responsive. Deliberately does *not* depend on quorum — restarting a node in a minority partition cannot restore quorum, so an orchestrator must not be told to try. |
| `GET /ready` | **Readiness.** `503` while no leader is known or the node is critically degraded, so a load balancer stops sending it traffic during an election. |
| `GET /metrics` | Prometheus text exposition. |

### Admin

| Endpoint | Purpose |
|---|---|
| `POST /admin/stepdown` | Graceful leadership transfer. Body `{"target":"node-2"}` optional. |
| `GET /admin/replication-status` | Per-follower `match_index`, lag, last contact, breaker state. |
| `POST /admin/snapshot` | Take a snapshot and return it — this is the backup format. |
| `POST /admin/restore` | Load a snapshot document (must not be the leader). |
| `POST /admin/become-follower` | Relinquish leadership without nominating a successor. |
| `POST /admin/resync` | Discard local state and re-sync from the leader's snapshot. |
| `GET /admin/log?limit=50` | Raw Raft log tail, for consistency auditing. |

### Chaos (`CHAOS_ENABLED=true` only — never in production)

Fault injection on the **Raft port only**, so the client API stays reachable and you can observe what a client sees while consensus is broken.

| Endpoint | Body | Effect |
|---|---|---|
| `POST /chaos/partition` | `{"peers":["node-2"],"direction":"both"}` | Blackhole RPCs to/from those peers |
| `POST /chaos/latency` | `{"ms":300}` | Add latency to every outbound RPC |
| `POST /chaos/drop` | `{"rate":0.3}` | Drop a fraction of outbound RPCs |
| `POST /chaos/freeze` | `{"frozen":true}` | Blackhole the entire consensus path |
| `POST /chaos/allocate` | `{"mb":64}` / `{"release":true}` | Retain heap, to drive the degradation path |
| `POST /chaos/reset` | — | Clear all injected faults |
| `GET /chaos/state` | — | Current fault state |

Unlike `docker network disconnect`, this can produce **asymmetric** partitions and sub-deadline latency — the shapes real incidents take.

### Error codes

| Status | Code | Meaning | Client action |
|---|---|---|---|
| 400 | `INVALID_ARGUMENT` | Malformed key, value or query | Fix the request |
| 404 | `NOT_FOUND` | Key absent | — |
| 421 | `NOT_LEADER` | Reached the wrong node and a leader hint is available | Follow the `leader` field |
| 503 | `NO_LEADER` | No leader appeared within the parking window (see below) | Retry (honour `Retry-After`) |
| 503 | `NO_QUORUM` | Majority unreachable | Retry; escalate if sustained |
| 503 | `DEGRADED` | Node shedding writes under memory pressure | Retry — another node will accept it |
| 503 | `OVERLOADED` | Concurrency bulkhead full | Back off |
| 503 | `LEADER_UNREACHABLE` | Follower could not forward to the leader | Retry |
| 504 | `TIMEOUT` | Entry did not commit within the budget | **Outcome unknown** — read back before retrying a non-idempotent change |

`421` vs `503` is a deliberate distinction: `421` carries a leader hint and must not be retried blindly, whereas `503` means "someone else may know better" and *is* safe for a load balancer to retry. The nginx config relies on exactly this.

A request that arrives while no leader is known is **parked** for up to half the request budget waiting for an election to finish, and only then answered with `503 NO_LEADER`. In practice an election completes in about a second, so clients see a slow success instead of an error.

---

## Configuration

All settings live in [`node/config.yaml`](node/config.yaml) and are overridable by environment variable via `${VAR:-default}`.

| Variable | Default | Notes |
|---|---|---|
| `NODE_ID` | `node-1` | Must be unique and stable |
| `CLUSTER_PEERS` | `node-1=node-1:9080,…` | All members including self |
| `CLUSTER_API_PEERS` | *(derived)* | Client addresses for leader forwarding. **Required when members share a host on different ports** |
| `HEARTBEAT_INTERVAL_MS` | `150` | |
| `ELECTION_TIMEOUT_MIN_MS` / `MAX_MS` | `800` / `1600` | Upper bound on failure detection |
| `RPC_TIMEOUT_MS` | `400` | Must be < `ELECTION_TIMEOUT_MIN_MS` |
| `CHECK_QUORUM_TIMEOUT_MS` | `1600` | Leader steps down if it cannot reach a majority |
| `PRE_VOTE` | `true` | Leave enabled |
| `SNAPSHOT_THRESHOLD_ENTRIES` | `1000` | Compaction trigger |
| `RAFT_FSYNC` | `true` | `false` trades durability for latency |
| `MAX_CONCURRENT_REQUESTS` | `256` | Bulkhead; excess is shed with `503` |
| `BREAKER_*` | `5` / `1000ms` / `2` | Circuit breaker thresholds |
| `CHAOS_ENABLED` | `true` | **Set `false` in production** |

**Timing invariants are validated at boot** and the process refuses to start if they are violated:

```
electionTimeoutMin  ≥ 3 × heartbeatInterval     (no spurious elections)
rpcTimeout          <     electionTimeoutMin    (a slow RPC cannot outlive an election)
checkQuorumTimeout  ≥     electionTimeoutMax    (no needless stepdowns)
electionTimeoutMin  <     electionTimeoutMax    (timeouts must be randomised)
cluster.peers       ≥ 3 members, including self
```

A cluster that "randomly loses its leader" is nearly always a timing misconfiguration, so this is a startup failure rather than a runtime mystery.

---

## Testing

```bash
npm install          # dev-only: typescript + @types/node
npm run typecheck
npm test             # 110 unit + 44 integration
```

| Suite | Count | What it covers |
|---|---|---|
| [`tests/unit/`](tests/unit/) | 110 | Log indexing and truncation under compaction, election restriction (§5.4.1), state-machine determinism and versioning, durable-log recovery from a torn write / a gap / a duplicated index, append-vs-rewrite serialisation, circuit-breaker state machine with a fake clock, YAML/config validation, Prometheus exposition format, routing, degradation thresholds, **and the chaos harness's own linearizability checker** |
| [`tests/integration/consensus.test.ts`](tests/integration/consensus.test.ts) | 18 | Real `RaftNode`s over an in-memory transport with exact fault injection |
| [`tests/integration/api.test.ts`](tests/integration/api.test.ts) | 26 | A real 3-node HTTP cluster with file-backed storage, end to end |

The integration tests assert **safety properties**, not just behaviour:

- Exactly one leader per term, sampled aggressively through 200 rounds of induced churn on a 5-node cluster
- A committed write survives a leader crash; an *uncommitted* write is provably absent afterwards
- A 2 | 3 split: the minority never commits, and reconverges on the majority's log after healing
- A leader isolated in a minority fails linearizable reads rather than serving stale data
- A restarted node recovers from its own disk, then catches up from the leader
- A node past the compaction boundary is caught up via `InstallSnapshot`
- Leadership transfer completes in well under one election timeout

The in-memory transport can break a **single direction** between two nodes, which is how the asymmetric-partition cases are tested — something `docker network disconnect` cannot express.

**A note on flakiness.** The integration tests drive real timers with an election timeout of 150–300 ms (in-process) and 250–500 ms (HTTP). Under heavy CPU contention — for example running them alongside a Docker image build — a node can miss a heartbeat deadline and a timing assertion can fail spuriously; that was observed once in roughly a dozen runs. Run them on an otherwise idle machine, or widen `TEST_TIMING` in [`tests/integration/harness.ts`](tests/integration/harness.ts) if your CI is noisy. The alternative — mocking the clock — would stop the tests exercising the real timer interactions that cause most consensus bugs.

---

## Chaos engineering

```bash
node scripts/chaos.ts        # full suite (~10 min)
node scripts/chaos.ts 1 3    # a subset
```

Five experiments, each with a continuous client workload across baseline → fault → recovery, verdicts computed from measurements rather than asserted:

| # | Experiment | Fault | Result |
|---|---|---|---|
| 1 | Leader node failure | `docker kill` the leader (SIGKILL — no graceful handover) | ✅ 10/10 — 1087 ms recovery, **0 client errors** |
| 2 | Network partition, follower isolated | `docker network disconnect` | ✅ 8/8 — 100% available, 7 ms reconvergence |
| 3 | Network partition, **leader** isolated | Symmetric chaos injection on the Raft port only | ⚠️ 12/13 — no split brain, no stale reads; 2 lost updates |
| 4 | Cascading failure | `docker pause` — a peer that accepts connections but never answers | ⚠️ 9/10 — cascade prevented (34 ms service p99); 9 lost updates |
| 5 | Resource exhaustion | Heap pressure on a follower, then the leader, then a hard `--memory=128m` limit | ✅ 12/12 — after fixing 2 defects it exposed |

Across all five: **0 acknowledged writes lost** of 4800+ per-replica checks, **0 stale linearizable reads**, **never two leaders in one term** across ~2400 role samples, and identical replica digests after every fault. The two partial results are the same finding — load-balancer retries duplicating a write, which the service cannot deduplicate — analysed as [Finding 1](../../chanuka-month6-chaos.md#finding-1) and limitation 7 below.

The workload runs three streams so each experiment produces independent evidence:

- **durability writes** to unique keys — every `2xx` is recorded and verified afterwards on *every* replica (the RPO = 0 check)
- **a monotonic register** written by a single writer with strictly increasing values — for a single-writer register, "a read never returns a value older than one an *earlier* read returned" is exactly the linearizability condition, so a violation is direct evidence of a stale read
- **linearizable reads**, which produce the read latency and availability numbers

The register check is subtler than it looks, and two of its earlier versions produced false positives that are worth knowing about:

1. **The writer must not advance its value while an outcome is unknown.** Incrementing after a timeout means two writes to the same key can be in flight, and if the older one lands last the register really does go backwards — a client-induced anomaly, not a stale read. The writer now re-sends the same value until it gets a definitive 2xx.
2. **Concurrent reads are not ordered.** Comparing every read against a running maximum flags legal histories: if reads A and B overlap in time, B may legitimately return an older value than A. The check compares each read only against reads that *completed before it started*, computed as a prefix-max over reads sorted by completion time.

Both were caught because they only ever "failed" inside fault windows, where latencies spread out — which is the signature of a checker bug rather than a system bug. The checker now has its own [8 unit tests](tests/unit/linearizability.test.ts) covering the sound and the unsound cases.

Results land in [`results/chaos-results.json`](results/) and `results/chaos-summary.md`. Full write-up with analysis: [`../../chanuka-month6-chaos.md`](../../chanuka-month6-chaos.md).

---

## Observability

**Metrics** (Prometheus, `/metrics`) — consensus: `raft_current_term`, `raft_is_leader`, `raft_role`, `raft_leader_elections_total`, `raft_leader_changes_total`, `raft_commit_index`, `raft_last_applied`, `raft_log_last_index`, `raft_snapshot_last_index`. Replication and failure detection: `raft_replication_lag_entries{peer}`, `raft_replication_lag_seconds{peer}`, `raft_peer_up{peer}`, `raft_quorum_available`, `raft_healthy_members`, `raft_rpc_duration_seconds{rpc,peer,result}`. Client SLIs: `config_requests_total{method,route,status}`, `config_request_duration_seconds`, `config_proposal_duration_seconds`, `config_read_index_duration_seconds`, `config_requests_shed_total`. Resilience: `circuit_breaker_state{peer}`, `node_degraded_mode`.

Route labels use the **template** (`/config/*key`), not the concrete path, so cardinality stays bounded no matter how many keys exist.

**Alerts** — [`prometheus/alerts.yml`](prometheus/alerts.yml) defines 16 rules plus SLI recording rules. Every rule carries a `runbook` annotation naming the section of the SRE runbook that handles it.

**Dashboard** — [`grafana/dashboards/distributed-config.json`](grafana/dashboards/distributed-config.json), provisioned automatically: consensus (leader, term, role timeline, elections/min), replication (per-peer lag in entries and seconds, commit vs applied, breaker state), client SLIs (rate by status, p99 vs SLO thresholds, availability, heap and degradation level).

**Logs** — one JSON object per line, every consensus-relevant line carrying `node_id`, `term` and `role`, which is what makes the chaos transcripts reconstructable after the fact.

```json
{"ts":"2026-07-29T19:23:58.512Z","level":"warn","msg":"became leader","node_id":"node-1","term":3,"role":"leader","last_log_index":247}
```

---

## Design decisions

**Zero runtime dependencies.** The image builds without touching a registry, there is no third-party code in the request path, and the whole thing is auditable. The cost is roughly 300 lines of infrastructure written by hand — a Prometheus registry, a YAML-subset parser, a router. For a Tier 1 service that everything else boots against, that trade is worth making. The YAML parser deliberately *throws* on any construct outside the subset it understands, so a config it cannot fully parse fails at boot rather than silently dropping settings.

**Separate client and Raft ports.** Enables consensus-only fault injection, keeps `/status` diagnosable during a partition, and means the Raft port can be firewalled independently.

**Leader forwarding instead of client-side leader discovery.** Any node accepts any request and forwards internally, so a plain round-robin load balancer is correct and clients need no cluster awareness. An `X-Config-Proxied` header breaks forwarding loops, so a stale leader hint degrades to a `421` rather than an infinite bounce.

**ReadIndex rather than reading from any replica.** Reading from a follower would be cheaper and would scale reads horizontally, but it cannot be linearizable — and the failure is silent, which is the worst property a config store can have. Clients that want that trade can ask for it explicitly with `?consistency=stale`, and the response says so.

**Overlapped fsync and replication.** The leader ships an entry to followers *while* its own fsync is in flight, and counts itself towards the commit quorum only at `persistedIndex` — never at `log.lastIndex`, so an entry that exists only in this node's memory can never be counted towards its own commit quorum. Durability is unchanged; a write costs `max(fsync, RTT)` instead of `fsync + RTT`. Measured effect on write p50: 16.7 ms → 10.8 ms. (Write p99 also fell from 90 ms to 42 ms over the same period, but that figure is confounded — a snapshot-pile-up bug was fixed in between, described next — so only the p50 improvement is attributable to this change alone.)

A side effect worth knowing: because the commit rule counts *any* majority, an entry acknowledged by both followers commits even if the leader's own fsync has not returned. That is safe under the election restriction — a leader that lost the entry cannot win a later election, because every voter that holds the entry will reject it — and it means a temporarily slow disk on the leader does not stall commits.

**Snapshots are guarded against pile-up.** `maybeSnapshot()` runs on every apply. Without a re-entrancy guard, every apply between crossing the compaction threshold and the compaction landing started *another* full snapshot, each rewriting the log file and blocking appends behind it. It showed up as a write p99 of 303 ms with a clean p50, and the snapshot counter confirmed a single threshold crossing had triggered the storm. One boolean fixed it.

**CheckQuorum and PreVote are on by default.** They are the difference between "a partition is a brief election" and "a partition is a stale-read incident" / "a rejoining node causes an outage". Both are cheap; neither is optional here.

**Liveness ≠ readiness.** `/health` never depends on quorum. A node in a minority partition is not sick, and restarting it cannot restore quorum — so Docker and Kubernetes must not be told to try.

**A degraded leader hands off leadership.** Under memory pressure a node sheds writes. On a follower that is free (the load balancer retries elsewhere), but on the leader it would make the entire cluster unwritable, because every node forwards writes to the leader. So the degradation hook transfers leadership first and degrades as a follower. Verified in chaos experiment 5.

**Passive LB health checks are disabled deliberately.** nginx counts every response listed in `proxy_next_upstream` towards `max_fails`, and cannot tell "this backend is broken" from "this backend correctly reported that the cluster has no leader right now". With passive ejection on, a single 223 ms election ejected all three backends and nginx served `502 no live upstreams` for the whole `fail_timeout` window — 64 client errors from an election that the cluster itself handled in under a quarter of a second. `max_fails=0` plus a 200 ms connect timeout trades a small tail latency for never converting a brief election into a multi-second outage. See [`nginx/nginx.conf`](nginx/nginx.conf).

**Group commit in the storage layer.** Concurrent proposals are coalesced into one write and one fsync, but each caller's promise resolves only after *its own* fsync has returned — throughput without weakening the durability contract.

**Every mutation of the log file goes through one ordered queue.** Appends and whole-file rewrites (compaction, follower truncation) used to run independently. Chaos experiment 5 — repeated restarts under load, with compaction firing — caught the consequence: a rewrite swapped the file out from under an append that was still queued, and the node came back with a **gap in its log** and refused to start. Appends and rewrites are now serialised in a single queue, a rewrite samples the log at execution time rather than at request time, and an append skips indices a rewrite has already written. This is the most serious defect the chaos suite found, and it would not have shown up in any single-fault test.

**A damaged log is repaired, not fatal.** On startup the log is truncated at the first torn or discontinuous record and the repair is logged at `error` level. Truncating is safe rather than lossy — anything genuinely committed exists on a majority, and the leader's consistency check back-fills from the truncation point — and it turns a crash loop that needs an operator into self-healing. The previous fail-fast behaviour is what surfaced the bug above, so it earned its keep, but refusing to start forever is the wrong response to recoverable damage.

**Requests are parked during an election, not rejected.** When a node has no leader to forward to it waits up to half the request budget for one to appear, rather than immediately returning `503`. An election takes about a second and the client budget is three, so this converts a burst of errors into slightly slow successes. It also removes the signal that makes load-balancer health checking dangerous here: a 503 storm during an election is indistinguishable, to nginx, from three broken backends.

---

## Known limitations

Honest scope boundaries for a prototype built in one session:

1. **Static membership.** `CLUSTER_PEERS` is fixed at boot; Raft joint consensus (§4) is not implemented. Adding or removing a member needs a rolling restart — see the runbook §7.1.
2. **No authentication or authorisation.** Anyone who can reach `:8080` can read and write any key, and reach `/admin/*`. A real deployment needs mTLS or a service mesh, plus authz on `/admin`.
3. **`/chaos/*` is enabled by default.** Convenient for this exercise, unacceptable in production. Set `CHAOS_ENABLED=false`.
4. **Whole-state snapshots, sent in one message.** Fine for a config store of thousands of keys; it would need chunking and streaming for a large data set.
5. **Writes scale only vertically.** Every write goes through one leader. That is inherent to single-Raft-group consensus; sharding across groups would be the next step.
6. **No client library.** Clients must handle `421` (follow the hint) and `503`/`504` (retry, and re-read after a `504` because the outcome is genuinely unknown).
7. **At-most-once semantics are not closed — and this is measurable.** `X-Request-Id` is recorded in the log for auditing, but there is no client session table, so a write that times out client-side and is retried can apply **twice, out of order**. Chaos experiments 1 and 3 measured the consequence: 1–6 times per fault window, a single-writer register moved *backwards* — the value went from 148 to 140 and stayed at 140 on all three replicas.

   To be precise about what this is and is not: the replicas agreed, nothing committed was lost, and no read returned data a replica did not hold. Consensus behaved correctly. What happened is a **lost update** at the client protocol layer: the first attempt at value 140 was still in flight when the client's 3 s deadline fired; the client retried; values 141–148 were then written; and the original 140 finally committed on top of them.

   No client-side discipline can prevent this, because after a timeout the outcome is genuinely unknown *and* the original request can still land. Two proper fixes, in order of preference:
   - **Client sessions with request deduplication** (Raft §6.3): keep `(clientId, requestId) -> result` in the state machine and return the cached result for a replay instead of applying it again.
   - **Compare-and-swap** (`If-Match: <version>`): the late duplicate fails its version precondition and is rejected.
8. **Single failure domain assumed.** Timings are tuned for a low-latency network; cross-region members would need much wider election timeouts.

---

## Repository layout

```
distributed-config/
├── node/
│   ├── src/
│   │   ├── consensus/          # raft.ts, log.ts, types.ts
│   │   ├── storage/            # persistence.ts (durable log), kv.ts (state machine)
│   │   ├── replication/        # transport.ts, peer-server.ts, circuit-breaker.ts, faults.ts
│   │   ├── api/                # server.ts, service.ts, router.ts
│   │   ├── resilience/         # degradation.ts
│   │   ├── observability/      # metrics.ts, logger.ts
│   │   ├── config/             # index.ts (validation), yaml.ts (parser)
│   │   ├── util/               # http.ts
│   │   └── index.ts            # bootstrap and graceful shutdown
│   ├── Dockerfile
│   ├── config.yaml
│   └── package.json
├── tests/
│   ├── unit/                   # 98 tests
│   └── integration/            # 44 tests + harness.ts
├── scripts/
│   ├── chaos.ts                # 5-experiment chaos suite
│   ├── load.ts                 # load generator / SLO gate
│   ├── verify-data.ts          # cross-node consistency verifier
│   └── lib/                    # cluster control, stats, workload
├── nginx/nginx.conf
├── prometheus/                 # prometheus.yml, alerts.yml
├── grafana/                    # provisioning + dashboard
├── deploy/kubernetes/          # StatefulSet manifest (reference, untested)
├── results/                    # chaos evidence (generated)
├── docker-compose.yml
├── tsconfig.json
└── README.md
```

## Running it

Local walkthrough, hosted-deployment options and a production hardening checklist are in the [top-level README](../../README.md). The short version:

```bash
docker compose up -d --build
node scripts/verify-data.ts          # 10 cross-node consistency checks
```

Then: load balancer at http://localhost:8080, Grafana at http://localhost:3000/d/distributed-config, Prometheus at http://localhost:9090.

---

## Companion documents

| Document | Contents |
|---|---|
| [`chanuka-month6-chaos.md`](../../chanuka-month6-chaos.md) | Chaos engineering report: hypotheses, method, measured results, analysis, recommendations |
| [`chanuka-month6-failover.md`](../../chanuka-month6-failover.md) | Failover architecture and demonstrations, with measured recovery times and data-integrity proofs |
| [`chanuka-month6-runbook.md`](../../chanuka-month6-runbook.md) | SRE runbook: SLOs, alerts, nine diagnosed failure modes, operational procedures |
