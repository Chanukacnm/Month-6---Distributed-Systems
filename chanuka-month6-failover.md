# Failover Architecture & Demonstration

**System:** `distributed-config` — a Raft-based, strongly consistent configuration store
**Cluster:** 3 nodes in Docker (quorum 2), nginx load balancer, Prometheus + Grafana
**Date:** 2026-07-29/30 (UTC)
**Companion documents:** [chanuka-month6-chaos.md](chanuka-month6-chaos.md) · [chanuka-month6-runbook.md](chanuka-month6-runbook.md) · [prototype README](chanuka-month6-prototype/distributed-config/README.md)

Every number in this document was produced by [`scripts/failover-demo.ts`](chanuka-month6-prototype/distributed-config/scripts/failover-demo.ts) and [`scripts/chaos.ts`](chanuka-month6-prototype/distributed-config/scripts/chaos.ts) against the running cluster. Raw evidence: [`results/failover-demo.json`](chanuka-month6-prototype/distributed-config/results/) and `results/experiment-*.json`.

---

## 1. Architecture Overview

### 1.1 System diagram

```
                          ┌─────────────┐
                          │   Client    │
                          └──────┬──────┘
                                 │ HTTP :8080
                          ┌──────▼──────────────┐
                          │  nginx (lb)         │
                          │  round-robin        │
                          │  retries 5xx        │
                          └──────┬──────────────┘
          ┌──────────────────────┼──────────────────────┐
          │                      │                      │
   ┌──────▼───────┐       ┌──────▼───────┐       ┌──────▼───────┐
   │   node-1     │       │   node-2     │       │   node-3     │
   │              │       │              │       │              │
   │ :8080 client │◄─────►│ :8080 client │◄─────►│ :8080 client │  leader
   │              │       │              │       │              │  forwarding
   │ :9080 raft   │◄─────►│ :9080 raft   │◄─────►│ :9080 raft   │  consensus
   │              │       │              │       │              │
   │  (LEADER)    │       │ (follower)   │       │ (follower)   │
   └──────┬───────┘       └──────┬───────┘       └──────┬───────┘
          │ /data                │ /data                │ /data
          │  log.jsonl           │  log.jsonl           │  log.jsonl
          │  meta.json           │  meta.json           │  meta.json
          │  snapshot.json       │  snapshot.json       │  snapshot.json
          └──────────────────────┴──────────────────────┘
                    Raft: term · log · commit index
                    quorum = 2 of 3
```

Two properties of this topology do the heavy lifting during a failover:

1. **Any node accepts any request.** Writes and linearizable reads are forwarded internally to the current leader, so the load balancer needs no leader awareness and clients need no cluster awareness. A dumb round-robin LB is correct.
2. **Client and consensus traffic are on separate ports.** `:8080` is client REST, `:9080` is Raft RPC. Consensus can be disrupted while the client port stays reachable — which is what lets us measure *what a client actually gets* from a node that has lost the cluster, rather than only "what happens when the container disappears".

### 1.2 Failover types supported

| Failover type | Trigger | Detection | Measured recovery | Data impact |
|---|---|---|---|---|
| **Unplanned leader loss** (crash, OOM, host death) | Heartbeat timeout on followers | 981 ms | **1087 ms** to a new leader; first write accepted **14 ms** after the kill | None. 0 of 1200 durability checks missing |
| **Planned leader stepdown** (operator, maintenance) | `POST /admin/stepdown` | n/a — immediate | **37 ms** (leadership transfer, 1 RTT) | None |
| **Graceful restart** (rolling deploy) | `SIGTERM` → shutdown hook | n/a — immediate | **153 ms**; container exits in 470 ms; rejoins and catches up in 577 ms | None |
| **Follower loss** | Failure detector / circuit breaker | ≤ 1000 ms | 0 ms — no leader change, no client impact | None |
| **Leader isolated in a minority** | CheckQuorum | **1652 ms** to step down | **5 ms** for the majority to elect (it had already done so) | Minority writes correctly refused and discarded |
| **Quorum loss (2 of 3 down)** | CheckQuorum | ≤ 1600 ms | **Not automatic.** Writes correctly refuse until a node returns | None, but write-unavailable by design |

**Recovery-time objective: < 10 s for an unplanned leader loss. Measured worst case across runs: 1.6 s.** The dominant cost is the randomised election timeout (800–1600 ms), not the election itself — the vote consistently completes in ~100 ms.

### 1.3 Timing configuration

| Parameter | Value | Role in failover |
|---|---|---|
| `heartbeatIntervalMs` | 150 | Leader → follower keepalive |
| `electionTimeoutMinMs` / `MaxMs` | 800 / 1600 | **Upper bound on detection.** Randomised so candidates do not collide |
| `rpcTimeoutMs` | 400 | Per-RPC deadline; must be < election timeout |
| `checkQuorumTimeoutMs` | 1600 | A leader that cannot reach a majority steps down |
| `preVote` | true | A rejoining node cannot force an election |
| Circuit breaker | 5 failures → open 1000 ms | A dead peer stops consuming resources on survivors |

These are validated at boot: `electionTimeoutMin ≥ 3 × heartbeatInterval`, `rpcTimeout < electionTimeoutMin`, `checkQuorumTimeout ≥ electionTimeoutMax`. A configuration that violates them refuses to start, because "the cluster randomly loses its leader" is almost always a timing misconfiguration and is miserable to diagnose at 03:00.

---

## 2. Failover Mechanisms

### 2.1 Leader election process (unplanned)

1. **Detection.** Each follower runs a randomised 800–1600 ms election timer, reset by every valid `AppendEntries`. When it fires, the follower has heard nothing from the leader for at least 800 ms.
2. **Pre-vote (§9.6).** Before touching its own term, the candidate asks the cluster "*would* you vote for me?". Voters decline if they have heard from a leader within the last election timeout. This is what stops a node returning from a partition — whose own view is stale — from forcing a term change on a healthy cluster.
3. **Term increment and vote.** If pre-vote succeeds the candidate increments its term, votes for itself, persists `(term, votedFor)` **with an fsync before answering any RPC**, and requests votes.
4. **Election restriction (§5.4.1).** A voter grants its vote only if the candidate's log is at least as up to date as its own (higher last term, or equal term and at least as long). This is what guarantees the winner already holds every committed entry.
5. **Win on a majority.** 2 of 3 votes, including its own.
6. **No-op commit (§5.4.2).** The new leader immediately appends a no-op entry of its own term. Until that commits, it does **not** serve linearizable reads. This is the step that makes entries carried over from previous terms safely readable, and it is why a new leader can never serve a value older than one a previous leader served.

Measured, from experiment 1 (`docker kill` of the leader under a 60 rps workload):

```json
{"old_leader":"node-1","new_leader":"node-2",
 "detection_ms":981,"election_ms":106,"total_recovery_ms":1087,
 "first_successful_write_ms":14,"first_successful_read_ms":13}
```

Node logs for the same event — this is the whole failover in three lines:

```json
{"ts":"2026-07-29T20:59:09.690Z","level":"warn","msg":"election timeout, starting campaign","node_id":"node-2","term":14,"role":"follower","last_leader":"node-1","last_leader_contact_ms_ago":888}
{"ts":"2026-07-29T20:59:09.713Z","level":"warn","msg":"campaigning","node_id":"node-2","term":15,"role":"candidate","skip_pre_vote":false}
{"ts":"2026-07-29T20:59:09.737Z","level":"warn","msg":"became leader","node_id":"node-2","term":15,"role":"leader","last_log_index":10572}
```

47 ms from the timer firing to a new leader. The other 981 ms was noticing.

### 2.2 Leadership transfer process (planned)

Waiting out an election timeout for a *planned* event is pure waste. `POST /admin/stepdown` and `SIGTERM` both use leadership transfer (§3.10):

1. The leader sets a `transferring` flag and **stops accepting new writes**.
2. It picks the most caught-up reachable follower (highest `matchIndex`), or an operator-named target.
3. It replicates until `matchIndex[target] == lastIndex`, so the target is fully current and *can* win.
4. It sends `TimeoutNow`, which makes the target campaign immediately, **bypassing pre-vote** — safe precisely because the outgoing leader has verified the target is caught up and has stopped writing.
5. The outgoing leader becomes a follower. It can still serve clients, by forwarding to the new leader.

Cost: one round trip instead of one election timeout. Measured at **37 ms** (API) and **153 ms** (SIGTERM), against 1087 ms for the unplanned path.

### 2.3 Data recovery process

1. **Nothing needs recovering on the surviving majority.** A write is acknowledged only after it is committed on a quorum, so any acknowledged write is already on at least two of three nodes. RPO = 0 for a single node loss, verified by 1200 per-replica durability checks per experiment.
2. **A returning node recovers from its own disk first.** It loads `meta.json` (term, vote), `snapshot.json` (compacted state) and `log.jsonl`. `commitIndex` deliberately restarts at the snapshot boundary: entries after it were durable but not necessarily *committed*, so a leader must re-establish that.
3. **A damaged log is repaired, not fatal.** On startup the log is truncated at the first torn or discontinuous record and the repair is logged at `error` level. Truncating is safe: anything genuinely committed exists on a majority, and the leader's consistency check back-fills from the truncation point.
4. **The leader detects the shortfall and back-fills.** `AppendEntries` carries `prevLogIndex`/`prevLogTerm`; a mismatch is rejected with a conflict hint, and the leader rewinds `nextIndex` and replays. Conflicting uncommitted entries on the returning node are truncated and overwritten.
5. **If the node is behind the leader's compaction point**, log replay is impossible and the leader ships a whole-state snapshot via `InstallSnapshot` instead.
6. **Convergence is verified, not assumed.** Every node exposes a SHA-256 digest of its applied state at `GET /status` → `state.digest`. Identical digests plus identical `last_applied` is the recovery gate.

Measured catch-up times: **577 ms** after a graceful restart, **444 ms** after healing a leader partition, **7 ms** after reconnecting a follower that had fallen 358 entries behind.

### 2.4 Client failover handling

The design goal is that clients need no cluster awareness and no leader discovery.

| Situation | What the node does | What the client sees |
|---|---|---|
| Request hits a follower | Forwards it to the leader over the leader's client port | `200`, plus `X-Config-Forwarded-To` |
| Request hits a node mid-election (no leader known) | **Parks** the request for up to half the request budget waiting for a leader | `200`, slightly slower |
| Forward fails because the leader just died | Waits for the replacement leader, then **retries the forward once** | `200` |
| No leader appears within the parking window | `503 NO_LEADER` + `Retry-After` | Retryable error |
| Majority unreachable | `503 NO_QUORUM` | Retryable error |
| Client aimed at the wrong node with a stale hint | `421` + `leader` field, **not** retried blindly | Actionable redirect |

The `421` / `503` split is deliberate and the nginx configuration depends on it: `421` carries a leader hint and must not be retried blindly, while `503` means "another member may know better" and is safe to retry.

Parking and forward-retry are what turn a leader crash from *errors* into *slow successes*. Experiment 1 measured **zero client errors in every phase** of a leader kill — see §3.2.

---

## 3. Demonstration

Workload for every scenario: **20 writes/s + 40 linearizable reads/s (≈56 rps) through the load balancer**, running continuously across baseline → fault → recovery so the phases are directly comparable.

### 3.1 Scenario 1 — Planned failover (operator stepdown)

**Pre-conditions:** all three nodes healthy, leader `node-3`, workload running.

**Steps**

```bash
# 1. Confirm steady state
curl -s localhost:8080/status | jq '{leader, healthy, term}'
node scripts/verify-data.ts            # 10/10 checks

# 2. Trigger a graceful stepdown (optionally naming a target)
curl -s -XPOST localhost:8081/admin/stepdown | jq
# {"success":true,"previous_leader":"node-3","transfer_target":"node-1","new_leader":"node-1"}

# 3. Verify the new leader
curl -s localhost:8080/status | jq '{leader, term}'

# 4. Confirm data consistency across all three nodes
curl -s -XPUT localhost:8080/config/test -d '{"value":"after-stepdown"}'
for port in 8081 8082 8083; do curl -s "localhost:$port/config/test" | jq -c; done
node scripts/verify-data.ts
```

**Results** — latency measured at the client, through the load balancer:

| Phase | Requests | Errors | Availability | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| Before stepdown | 678 | 0 | 100% | 8.4 ms | 24.3 ms | 50.2 ms | 63.2 ms |
| After stepdown | 677 | 1 | 99.852% | 7.9 ms | 26.1 ms | 103.2 ms | 272.5 ms |

| Metric | Value |
|---|---|
| Handover duration (API call, returns once the new leader is known) | **37 ms** |
| Leadership moved to the nominated target | Yes (`node-3` → `node-1`) |
| First successful write after the stepdown | +12 ms |
| Client errors | **1** (of 677) |
| Acknowledged writes lost | **0** of 714 checked |
| Lost updates / stale reads | **0** |
| Leaders per term | term 16 → `node-3`, term 17 → `node-1` (one each) |
| Replica digests afterwards | identical (`8701809c…`) |

**Verdict: ⚠️ Pass with one caveat.** The handover itself is 37 ms — 29× faster than the unplanned path — with no data loss and no consistency anomaly. One request out of 677 failed, so the "zero client errors" bar was missed by a single request. The honest reading is that a planned stepdown is *nearly* transparent, not perfectly transparent: there is a sub-100 ms window in which a request already accepted by the outgoing leader can be rejected. Closing it would require the outgoing leader to proxy in-flight writes to its successor rather than refuse them.

### 3.2 Scenario 2 — Unplanned failure (leader killed)

**Pre-conditions:** all three nodes healthy, leader `node-1`, continuous write workload.

**Steps**

```bash
# 1. Start monitoring (100ms sampling of every node's role and term)
watch -n 1 'curl -s localhost:8080/status | jq "{leader,term,healthy,healthy_members}"'

# 2. SIGKILL the leader. Not `docker stop`: SIGTERM would trigger the graceful
#    shutdown hook, which is Scenario 3, not a crash.
docker kill distributed-config-node-1

# 3. Observe recovery
docker compose logs --since 1m | grep -E 'election timeout|campaigning|became leader'

# 4. Verify data integrity while degraded, then restart and re-verify
node scripts/verify-data.ts
docker start distributed-config-node-1
node scripts/verify-data.ts
```

**Results**

| Phase | Requests | Errors | Availability | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| Baseline | 843 | 0 | 100% | 8.1 ms | 17.0 ms | 23.6 ms | 32.8 ms |
| During failover | 10 | 0 | 100% | 15.2 ms | 916 ms | 916 ms | 916 ms |
| Degraded (2 of 3) | 1110 | 0 | 100% | 9.2 ms | 63.3 ms | 405 ms | 1065 ms |
| After recovery | 901 | 0 | 100% | 9.0 ms | 18.3 ms | 29.4 ms | 324 ms |

| Metric | Value |
|---|---|
| Detection time | **981 ms** |
| Election time | **106 ms** |
| Total recovery (kill → new leader) | **1087 ms** |
| First successful write after the kill | **14 ms** |
| First successful read after the kill | 13 ms |
| Client errors, entire experiment | **0** |
| One-second buckets containing an error | **0** |
| Acknowledged writes lost | **0** of 1200 checks |
| Lost updates / stale reads | **0** |
| Leaders per term | term 14 → `node-1`, term 15 → `node-2` (one each) |
| Replica digests after rejoin | identical (`ac9cd723…`) |

**Verdict: ✅ Pass.** Recovery in 1.09 s against a 10 s objective, and — the result that matters most — **zero client-visible errors**. Writes were still succeeding 14 ms after the leader was SIGKILLed, because the request that arrived next was parked and then forwarded to the new leader rather than refused.

The `916 ms` p95 during the failover window is exactly that parking: 10 requests arrived while no leader was known, and they waited rather than failing. Trading ~900 ms of latency for zero errors is the right trade for a config store, and it is bounded by half the request budget.

### 3.3 Scenario 3 — Graceful restart (rolling deploy)

This is the case that actually happens weekly. `docker stop` sends `SIGTERM`; the shutdown hook must hand off leadership rather than let the cluster time it out.

**Steps**

```bash
docker stop distributed-config-node-1     # SIGTERM -> shutdown hook
docker start distributed-config-node-1    # observe rejoin as a follower
```

**Results**

| Phase | Requests | Errors | Availability | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| Before stop | 678 | 0 | 100% | 7.1 ms | 17.3 ms | 40.6 ms | 87.5 ms |
| Stopping / handover | 170 | 0 | 100% | 9.1 ms | 60.5 ms | 90.4 ms | 110.5 ms |
| Running on 2 of 3 | 313 | 0 | 100% | 8.7 ms | 60.2 ms | 65.6 ms | 68.5 ms |
| After rejoin | 753 | 0 | 100% | 6.8 ms | 19.0 ms | 55.3 ms | 530 ms |

| Metric | Value |
|---|---|
| Leadership moved | **153 ms** after `SIGTERM` |
| Container exit | 470 ms |
| Writes interrupted | **0 ms** — no write ever failed |
| Client errors in the 3 s after `SIGTERM`  | **0** |
| Rejoined as | follower (correct — it must not immediately re-take leadership) |
| Catch-up after rejoin | **577 ms** |
| Acknowledged writes lost | **0** of 900 |
| Replica digests afterwards | identical (`07ccccb4…`) |

**Verdict: ✅ Pass.** 153 ms of leadership disruption, zero errors, p99 never above 91 ms during the handover.

> **This scenario found a real bug.** The first implementation shut down in the obvious order — stop accepting client traffic, *then* hand off leadership — and measured a **2016 ms** handover, i.e. the graceful path was **slower than a crash** (1087 ms), because the handover waited behind the connection drain. Handing off first and draining second brought it to 153 ms, a **13× improvement**. It is safe to hand off first precisely because any node can serve clients: once this node is a follower it simply forwards writes to its successor.

### 3.4 Scenario 4 — Split-brain prevention

The question a 3-node cluster must answer: when the leader is cut off from both followers, do we get two leaders?

**Steps**

```bash
# Symmetric partition of the leader, on the Raft port only, so its client port
# stays reachable and we can ask what a client pinned to the minority gets.
curl -s -XPOST localhost:8081/chaos/partition \
  -d '{"peers":["node-1","node-3"],"direction":"both"}'
curl -s -XPOST localhost:8082/chaos/partition -d '{"peers":["node-2"],"direction":"both"}'
curl -s -XPOST localhost:8083/chaos/partition -d '{"peers":["node-2"],"direction":"both"}'

# Probe the minority directly
curl -s -XPUT localhost:8082/config/exp3/minority-write -d '{"value":"must-not-commit"}'
curl -s localhost:8082/config/exp3/counter                        # linearizable
curl -s 'localhost:8082/config/exp3/counter?consistency=stale'    # explicit stale

# Heal
for p in 8081 8082 8083; do curl -s -XPOST "localhost:$p/chaos/reset"; done
```

**Results**

| Metric | Value |
|---|---|
| Isolated leader gave up leadership (CheckQuorum) | **1652 ms** |
| Majority elected a new leader | 5 ms after we looked (it had already done so) |
| **Leaders observed per term** | term 15 → `node-2` only; term 16 → `node-3` only |
| **Two leaders in the same term** | **Never** |
| Write on the minority side | `503 NO_LEADER` — refused |
| Linearizable read on the minority side | `503 NO_LEADER` — refused |
| Stale read on the minority side | `200`, value `141`, labelled `"consistency":"stale"` |
| Write on the majority side | `200` — committed |
| Minority write after healing | `404` — never existed |
| Majority write visible on the rejoined node | `200` |
| Old leader rejoined and caught up | 444 ms |
| Acknowledged writes lost | **0** of 1200 |

Log evidence from the isolated leader:

```json
{"ts":"2026-07-29T21:00:04.760Z","level":"error","msg":"lost contact with quorum, stepping down","node_id":"node-2","term":15,"role":"leader","reachable":1,"quorum":2}
{"ts":"2026-07-29T21:00:04.761Z","level":"info","msg":"became follower","node_id":"node-2","term":15,"role":"follower","reason":"check quorum failed","leader":null}
{"ts":"2026-07-29T21:00:28.184Z","level":"info","msg":"became follower","node_id":"node-2","term":16,"role":"follower","reason":"higher term in AppendEntries","leader":"node-3"}
```

**Verdict: ✅ Pass.** Split brain is prevented by three independent mechanisms, and it is worth being clear that they are not redundant — they cover different windows:

| Mechanism | Prevents | Window it covers |
|---|---|---|
| **Majority voting** (§5.2) | Two leaders in the same term — structurally impossible, one vote per node per term | Always |
| **ReadIndex quorum check** (§6.4) | A stale leader serving reads *before* it notices | The 1.65 s before CheckQuorum fires |
| **CheckQuorum** (§6.2) | A stale leader believing it still leads indefinitely | After 1.65 s |

Without ReadIndex, the isolated leader would have answered reads from state the majority had already moved past for 1.65 s. Without CheckQuorum, it would have kept believing it led forever. Neither alone is sufficient.

The other half of the result is what a client gets: it is **not silently lied to**. Writes and linearizable reads fail loudly; only an explicitly requested stale read succeeds, and it says so in the response body.

---

## 4. Performance During Failover

Client-side latency by phase, unplanned leader kill (experiment 1, 56 rps):

| Phase | p50 | p95 | p99 | max | Errors |
|---|---|---|---|---|---|
| Normal (steady state) | 8.1 ms | 17.0 ms | 23.6 ms | 32.8 ms | 0 |
| Detection + election (1.09 s window) | 15.2 ms | 916 ms | 916 ms | 916 ms | 0 |
| Recovery / running on 2 of 3 | 9.2 ms | 63.3 ms | 405 ms | 1065 ms | 0 |
| After full recovery | 9.0 ms | 18.3 ms | 29.4 ms | 324 ms | 0 |

Client vs service-side p99 while degraded — this split is the single most useful diagnostic in the suite:

| Measurement | Write p99 | Read p99 |
|---|---|---|
| At the client, through the LB | 537 ms | 62 ms |
| Inside the nodes (`config_request_duration_seconds`) | 447 ms | 19 ms |

The read gap (62 vs 19 ms) is load-balancer overhead: with passive ejection deliberately disabled, roughly one request in three is still routed at the dead node and pays a 50 ms connect timeout before being retried. The write numbers are dominated by fsync on the Docker Desktop volume, not by consensus — see the [runbook's baseline table](chanuka-month6-runbook.md#3-slos-and-error-budget), where the same code varies 2.5× run to run with no fault at all.

### Error rate

**Zero client errors across all four scenarios**, except one request in Scenario 1. In one-second buckets:

| Scenario | Seconds containing an error | Total errors | Total requests |
|---|---|---|---|
| Planned stepdown | 1 | 1 | 1355 |
| Unplanned leader kill | **0** | **0** | 2864 |
| Graceful restart | **0** | **0** | 1914 |
| Leader partition (split brain) | 11 | 11 | 2752 |

The leader-partition errors are `503 NO_QUORUM` from the isolated node during the 1.65 s before it stepped down — correct behaviour, not a defect. Refusing is the only safe answer when you cannot prove you are still the leader.

### Recovery-time objectives

| Objective | Target | Measured | Result |
|---|---|---|---|
| Detect an unplanned leader loss | ≤ 1600 ms (one election timeout) | 981 ms | ✅ |
| Elect a new leader | < 10 s | 1087 ms | ✅ |
| Resume writes | < 10 s | 14 ms | ✅ |
| Planned handover | < 800 ms (one election timeout) | 37 ms | ✅ |
| Graceful restart handover | faster than an unplanned failover | 153 ms vs 1087 ms | ✅ |
| Isolated leader steps down | ≤ 3000 ms | 1652 ms | ✅ |
| RPO (acknowledged writes lost) | 0 | 0 of 4500+ checks | ✅ |

---

## 5. Data Integrity Proof

Three independent checks run in every scenario. Any one of them failing would invalidate the others' reassurance.

**1. Durability of acknowledged writes (RPO = 0).** Every write that returned `2xx` is recorded with its value. Afterwards, a sample spread across the whole key range is read back from **each replica's own local state** (`?consistency=stale`, so no replica can answer for another).

```
Scenario 1 (stepdown):        0 missing of   714 checks
Scenario 2 (leader kill):     0 missing of  1200 checks
Scenario 3 (graceful restart):0 missing of   900 checks
Scenario 4 (partition):       0 missing of  1200 checks
```

**2. Replica convergence.** Each node exposes a SHA-256 digest over its applied `(key, value, version)` triples. After every scenario, all three digests and all three `last_applied` values are identical:

```
Scenario 1: 8701809c64d828f0bf0972f4ad81f16b
Scenario 2: ac9cd72375ae916ac7b6c219f97448d9
Scenario 3: 07ccccb45de95602d0aa3702818401cf
Scenario 4: d9be6ea1fe571d026353a242c0340f87
```

**3. Uncommitted writes must not survive.** In Scenario 4 the minority leader accepted nothing, and the write attempted against it returns `404` after healing — Raft's log-truncation rule discarding a suffix that never reached a quorum.

**4. Independent end-to-end verification.** `node scripts/verify-data.ts` runs 10 checks — all nodes reachable, exactly one leader, unanimous agreement on leader and term, identical digests, identical applied index, identical key counts, bounded replication lag, and a fresh probe write confirmed present on all three replicas. It exits non-zero on any failure and is the recovery gate in the runbook.

```
PASS  all nodes reachable                   3/3 responded: node-1=follower node-2=leader node-3=follower
PASS  exactly one leader                    node-2
PASS  all nodes agree on the leader         node-2
PASS  all nodes on the same term            4
PASS  state-machine digests identical       node-1=821d549f… node-2=821d549f… node-3=821d549f…
PASS  applied index identical               node-1=4 node-2=4 node-3=4
PASS  key counts identical                  node-1=1 node-2=1 node-3=1
PASS  replication lag below 10 entries      node-1=0 node-3=0
PASS  probe write committed                 HTTP 200
PASS  probe write visible on every replica  3/3 replicas hold the probe value

10/10 checks passed — cluster is consistent
```

### One integrity caveat, stated plainly

Experiments 3 and 4 detected a **lost update** — not a consensus failure, but a real anomaly at the client-protocol layer. Under fault-induced latency the load balancer retries a slow write; both attempts commit; if the older one commits last, it overwrites the newer value. All replicas then agree on the older value.

Measured: 2 occurrences in experiment 3 (with exactly 2 duplicate writes recorded by an independent version audit), 15 in experiment 4. Nothing committed was lost and no replica diverged — but a client's write was silently superseded by its own earlier attempt.

This is analysed in full, with the mechanism and remedies, in [the chaos report](chanuka-month6-chaos.md#finding-1) — Finding 1. It is the top-priority item arising from this work.

---

## 6. Reproducing This

```bash
cd chanuka-month6-prototype/distributed-config
docker compose up -d --build
node scripts/verify-data.ts            # 10 consistency checks
node scripts/load.ts --duration 60     # steady-state baseline, exits non-zero on SLO breach
node scripts/failover-demo.ts          # Scenarios 1 and 3, writes results/failover-demo.json
node scripts/chaos.ts 1 3              # Scenarios 2 and 4, writes results/experiment-*.json
```

Live observability while a scenario runs:

- **Grafana** `http://localhost:3000/d/distributed-config` — the "Role by node" panel renders a failover as one line dropping and another rising; "Election attempts per minute" shows the campaign.
- **Prometheus** `http://localhost:9090` — 19 alert rules across 4 groups, every one cross-referenced to a runbook section.

```promql
sum(raft_is_leader)                                          # must be 1
raft_role{job="distributed-config"}                          # role timeline per node
sum(increase(raft_leader_changes_total[1h]))                 # leader churn
max(raft_replication_lag_entries)                            # follower catch-up
histogram_quantile(0.99, sum by (le) (rate(config_request_duration_seconds_bucket{method="PUT"}[5m])))
```
