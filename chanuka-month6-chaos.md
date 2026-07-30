# Chaos Engineering Report

## Experiment Overview

| Field | Value |
|---|---|
| **System under test** | `distributed-config` — Raft-based, strongly consistent configuration store |
| **Test environment** | 3-node Docker cluster (quorum 2) + nginx load balancer + Prometheus + Grafana, on Docker Desktop / WSL2, Windows 10 |
| **Date** | 2026-07-29 / 2026-07-30 (UTC) |
| **Duration** | 5 experiments, 52–68 s each under load, ~6 min of fault injection; ~4 h including iteration on the findings |
| **Client workload** | 20 writes/s + 40 linearizable reads/s (≈56 rps) through the load balancer, running continuously across baseline → fault → recovery |
| **Harness** | [`scripts/chaos.ts`](chanuka-month6-prototype/distributed-config/scripts/chaos.ts) — verdicts computed from measurements, not asserted by hand |
| **Raw evidence** | [`results/experiment-*.json`](chanuka-month6-prototype/distributed-config/results/), `results/chaos-summary.md`, `results/chaos-run*.log` |
| **Companion docs** | [failover architecture](chanuka-month6-failover.md) · [SRE runbook](chanuka-month6-runbook.md) · [prototype README](chanuka-month6-prototype/distributed-config/README.md) |

### How each experiment is measured

Three independent probes run for the whole duration of every experiment, so that a single fault produces evidence about availability, durability *and* correctness at once:

1. **Durability writes** to unique keys. Every `2xx` is recorded; afterwards a sample spread across the whole key range is read back from **each replica's own local state** (`?consistency=stale`, so no replica can answer on another's behalf). This is the RPO = 0 check.
2. **A monotonic register**: one key, written by a single writer with strictly increasing values. For a single-writer register, "no read returns a value older than one an *earlier* read returned" is exactly the linearizability condition.
3. **Linearizable reads** of that register, which produce the read latency and availability numbers.

Plus, per experiment: a 50–200 ms sampler of every node's role and term (the split-brain oracle), the leader's own replication and circuit-breaker state, and a service-side latency reading from Prometheus for comparison against the client-side number.

---

## Hypothesis

**Overall:** the cluster tolerates the loss of any single node — by crash, network partition, freeze, or resource exhaustion — without losing an acknowledged write, without serving a stale linearizable read, and without ever electing two leaders in the same term. Recovery from an unplanned leader loss completes in under 10 s. When the system *cannot* satisfy its consistency guarantee, it fails loudly rather than degrading silently.

**Explicitly not claimed:** that a 3-node cluster survives two simultaneous failures. Quorum is 2 of 3; with two nodes down, writes and linearizable reads *must* fail. Verifying that they fail cleanly — rather than splitting the brain — is part of the test.

---

## Steady State Definition

| Metric | Expected value | Measured (45 s, no fault) |
|---|---|---|
| Availability | 100% | **100%** (2542 requests, 0 errors) |
| Write latency P99 | < 100 ms | **78.3 ms** |
| Read latency P99 | < 50 ms | **26.8 ms** |
| Error rate | 0% | **0%** |
| Stale reads | 0 | **0** |
| Acknowledged writes lost | 0 | **0** of 600 checks |
| Leaders | exactly 1 | 1 |
| Replica divergence | none | identical digests on all 3 nodes |

Reproduce: `node scripts/load.ts --duration 45` (exits non-zero on any SLO breach).

### A caveat about the write-latency baseline

Four baseline runs of identical code on the same cluster:

| Run | Write p50 | Write p99 | Read p50 | Read p99 |
|---|---|---|---|---|
| 60 s | 10.8 ms | 42.0 ms | 5.1 ms | 19.5 ms |
| 45 s | 12.9 ms | 54.7 ms | 5.4 ms | 23.1 ms |
| 45 s | 12.3 ms | **106.8 ms** | 6.0 ms | 23.7 ms |
| 45 s | 12.1 ms | 78.3 ms | 5.9 ms | 26.8 ms |

The write p99 varies 2.5× while p50 and both read percentiles barely move. A write costs one fsync and a read costs none, so this is fsync latency on the Docker Desktop virtiofs volume, not consensus. One run breached the 100 ms SLO **with no fault injected at all.**

Two consequences for how this report should be read:

- The 100 ms write SLO is marginal *on this platform*. It should be re-derived against production storage.
- **Latency during a fault is judged against a separate, explicitly stated objective** (p99 < 1.5 s while a fault is active), not against the steady-state SLO. Holding a 20-second fault window to a target defined for a healthy cluster is not a meaningful test: the SLO is measured over 30 days, and 20 s of elevated latency consumes ~0.08% of a 43.2-minute monthly budget. What matters during a fault is that latency stays *bounded* and requests still succeed. Both numbers are reported throughout.

---

## Experiments

### Experiment 1: Leader Node Failure

**Hypothesis:** when the leader process is killed outright, the surviving majority detects it within one election timeout (≤ 1.6 s), elects a new leader in under 10 s, loses no acknowledged write, and never serves a stale read.

**Method**

```bash
# Steady-state workload: 20 writes/s + 40 linearizable reads/s via the LB.
# SIGKILL, not `docker stop` — SIGTERM triggers the graceful shutdown hook,
# which is a *planned* failover and is measured separately.
docker kill distributed-config-node-1

# Poll /status on all three nodes every 100ms to timestamp detection and election.
# Then restart and observe rejoin + catch-up.
docker start distributed-config-node-1
```

**Observations**

- Time to detect failure: **981 ms** — a follower's randomised election timer fired after 888 ms without leader contact.
- Time to elect a new leader: **106 ms** (pre-vote round + real vote + no-op append).
- Total recovery: **1087 ms**.
- First successful client write after the kill: **14 ms**. The request that arrived next was *parked* until the new leader appeared, then forwarded — so it succeeded rather than failing.
- Data consistency verified: **yes** — 0 of 1200 per-replica durability checks missing; all three digests identical after rejoin.
- Client errors during failover: **0**. Not one request in 2864 failed, in any phase.

**Results**

| Phase | Requests | Errors | Availability | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| Baseline | 843 | 0 | 100% | 8.1 ms | 17.0 ms | 23.6 ms | 32.8 ms |
| During failover (1.09 s) | 10 | 0 | 100% | 15.2 ms | 916 ms | 916 ms | 916 ms |
| Degraded (2 of 3 nodes) | 1110 | 0 | 100% | 9.2 ms | 63.3 ms | 405 ms | 1065 ms |
| After recovery | 901 | 0 | 100% | 9.0 ms | 18.3 ms | 29.4 ms | 324 ms |

| Check | Expected | Measured | Result |
|---|---|---|---|
| Failure detected within one election timeout | ≤ 1600 ms | 981 ms | ✅ |
| New leader elected | < 10 s | 1087 ms | ✅ |
| Writes recovered | < 10 s | 14 ms | ✅ |
| No acknowledged write lost | 0 missing | 0 of 1200 | ✅ |
| Replicas identical after rejoin | one digest | `ac9cd723…` | ✅ |
| Register never moved backwards | 0 violations | 0 | ✅ |
| No split brain | ≤ 1 leader per term | term 14 → node-1, term 15 → node-2 | ✅ |
| Availability on 2 of 3 nodes | ≥ 99.9% | 100% | ✅ |
| Write p99 while degraded | < 1500 ms | 537 ms client / 447 ms service | ✅ |
| Availability restored | ≥ 99.9% | 100% | ✅ |

**Logs** — the entire failover in three lines:

```json
{"ts":"2026-07-29T20:59:09.690Z","level":"warn","msg":"election timeout, starting campaign","node_id":"node-2","term":14,"role":"follower","last_leader":"node-1","last_leader_contact_ms_ago":888}
{"ts":"2026-07-29T20:59:09.713Z","level":"warn","msg":"campaigning","node_id":"node-2","term":15,"role":"candidate","skip_pre_vote":false}
{"ts":"2026-07-29T20:59:09.737Z","level":"warn","msg":"became leader","node_id":"node-2","term":15,"role":"leader","last_log_index":10572}
```

**Analysis.** 47 ms from the timer firing to a new leader; the other 981 ms was *noticing*. Failure detection, not consensus, dominates recovery — so the lever for faster failover is the election timeout, and its floor is set by how much heartbeat jitter you can tolerate without spurious elections. At `3 × heartbeatInterval` we are already near that floor.

The `916 ms` p95 in the failover window is the parking mechanism: requests arriving with no known leader wait rather than fail. Trading ~900 ms of latency for zero errors is the right call for a config store, and it is bounded by half the request budget.

**Verdict: ✅ Pass** — 10 of 10 checks.

---

### Experiment 2: Network Partition (follower isolated)

**Hypothesis:** removing one follower from the network leaves a quorum of 2 of 3, so the cluster stays fully available with no leader change; the isolated node falls behind and re-syncs automatically on reconnect.

**Method**

```bash
docker network disconnect config-net distributed-config-node-1
# ... 20s under load ...
docker network connect --alias node-1 config-net distributed-config-node-1
```

**Observations**

- Availability during the partition: **100%** — 1269 requests, 0 errors. Clients never saw the partition.
- Leader change: **none**. The majority (leader + one follower) kept committing throughout.
- The isolated follower fell **358 entries** behind.
- The leader's circuit breaker to it went **open → half-open**, so heartbeats stopped burning a 400 ms RPC deadline each and settled into one probe per second.
- Re-convergence after reconnect: **7 ms**. 358 entries were shipped and applied in a single `AppendEntries` batch.

**Results**

| Phase | Requests | Errors | Availability | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| Baseline | 847 | 0 | 100% | 8.8 ms | 27.6 ms | 51.8 ms | 98.0 ms |
| During partition | 1269 | 0 | 100% | 10.8 ms | 78.9 ms | 225 ms | 1073 ms |
| After reconnect | 1664 | 0 | 100% | 7.2 ms | 22.5 ms | 44.8 ms | 295 ms |

| Check | Expected | Measured | Result |
|---|---|---|---|
| Availability maintained | ≥ 99.9% | 100% | ✅ |
| No leader change | unchanged | unchanged | ✅ |
| Write p99 during partition | < 1500 ms | 316 ms client / 247 ms service | ✅ |
| Isolated peer detected unreachable | breaker not closed | half-open | ✅ |
| Reconnected node caught up | lag → 0 | 7 ms | ✅ |
| Replicas identical afterwards | one digest | identical | ✅ |
| No acknowledged write lost | 0 missing | 0 of 1200 | ✅ |
| Register never moved backwards | 0 violations | 0 | ✅ |

**Analysis.** A single-follower partition is a non-event for clients, which is exactly what a 3-node cluster is for. Two details are worth noting.

First, the *cost* of the partition is invisible in availability but visible in the tail: p99 rose from 52 ms to 225 ms. Some of that is the load balancer still routing ~1/3 of requests at an unreachable IP and paying a connect timeout before retrying — a deliberate configuration trade-off (see Finding 3). The rest is the leader's replication loop retrying a peer it cannot reach.

Second, **fault tolerance went to zero for 20 seconds** even though availability stayed at 100%. This is the most dangerous state a 3-node cluster can be in, and nothing about the client experience signals it. That is precisely why `NodeDown` is a P2 page rather than a ticket, and why `raft_healthy_members` is the first panel on the dashboard.

**Verdict: ✅ Pass** — 8 of 8 checks.

---

### Experiment 3: Network Partition Isolating the Leader (split-brain prevention)

**Hypothesis:** a leader cut off from both followers cannot commit, must stop claiming leadership, and must refuse linearizable reads; the majority elects a new leader; no two nodes ever lead the same term; writes attempted on the minority side never appear after healing.

**Method**

```bash
# Symmetric fault on the Raft port ONLY, injected from both sides. The isolated
# node's client port stays reachable, so we can ask the question that matters:
# what does a client talking to the minority actually get?
curl -XPOST localhost:8082/chaos/partition -d '{"peers":["node-1","node-3"],"direction":"both"}'
curl -XPOST localhost:8081/chaos/partition -d '{"peers":["node-2"],"direction":"both"}'
curl -XPOST localhost:8083/chaos/partition -d '{"peers":["node-2"],"direction":"both"}'

# Probe the minority directly for a write, a linearizable read and a stale read.
# Then heal with POST /chaos/reset on every node.
```

`docker network disconnect` can only produce symmetric, total partitions and takes the client port down with it. In-process injection on the consensus path is what makes the minority observable.

**Observations**

- The isolated leader gave up leadership after **1652 ms**, via CheckQuorum.
- The majority had already elected a new leader by the time we looked (**5 ms**).
- **Leaders per term: term 15 → `node-2` only, term 16 → `node-3` only. Two leaders in the same term: never.**
- Write on the minority: **`503 NO_LEADER`** — refused.
- Linearizable read on the minority: **`503 NO_LEADER`** — refused.
- Stale read on the minority: **`200`, value `141`, labelled `"consistency":"stale"`** — served, but explicitly marked.
- Write on the majority: **`200`** — committed.
- The minority's attempted write returned **`404` after healing**: it never existed.
- Old leader rejoined and caught up in **444 ms**.

**Results**

| Phase | Requests | Errors | Availability | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| Baseline | 848 | 0 | 100% | 8.8 ms | 18.9 ms | 26.9 ms | 46.3 ms |
| During partition | 1034 | 11 | 98.94% | 6.6 ms | 20.5 ms | 1009 ms | 1014 ms |
| After healing | 870 | 0 | 100% | 8.9 ms | 17.9 ms | 24.3 ms | 1009 ms |

Errors during the partition: 10 × `NO_QUORUM`, 1 × `HTTP 504`. All from the isolated node during the 1.65 s before it stepped down — correct behaviour.

| Check | Expected | Measured | Result |
|---|---|---|---|
| Isolated leader stepped down | ≤ 3000 ms | 1652 ms | ✅ |
| Majority elected a new leader | < 10 s | 5 ms | ✅ |
| **No split brain** | ≤ 1 leader per term | 1 per term | ✅ |
| Minority write refused | not 200 | 503 `NO_LEADER` | ✅ |
| Minority linearizable read refused | not 200 | 503 `NO_LEADER` | ✅ |
| Minority stale read served and labelled | 200 + `stale` | 200, `"consistency":"stale"` | ✅ |
| Majority accepted writes | 200 | 200 | ✅ |
| Minority write absent after healing | 404 | 404 | ✅ |
| Majority write present on rejoined node | 200 | 200 | ✅ |
| Old leader rejoined and caught up | lag → 0 | 444 ms | ✅ |
| Replicas identical afterwards | one digest | `d9be6ea1…` | ✅ |
| No acknowledged write lost | 0 missing | 0 of 1200 | ✅ |
| **Register never moved backwards** | 0 violations | **2 violations** | ❌ |

**Logs**

```json
{"ts":"2026-07-29T21:00:04.760Z","level":"error","msg":"lost contact with quorum, stepping down","node_id":"node-2","term":15,"role":"leader","reachable":1,"quorum":2}
{"ts":"2026-07-29T21:00:04.761Z","level":"info","msg":"became follower","node_id":"node-2","term":15,"role":"follower","reason":"check quorum failed","leader":null}
{"ts":"2026-07-29T21:00:28.184Z","level":"info","msg":"became follower","node_id":"node-2","term":16,"role":"follower","reason":"higher term in AppendEntries","leader":"node-3"}
```

**Analysis.** Split brain is prevented by three mechanisms that are *not* redundant — they cover different windows:

| Mechanism | Prevents | Window |
|---|---|---|
| Majority voting (§5.2) | Two leaders in one term — structurally impossible | Always |
| ReadIndex quorum check (§6.4) | A stale leader serving reads before it notices | The 1.65 s before CheckQuorum fires |
| CheckQuorum (§6.2) | A stale leader believing it leads indefinitely | After 1.65 s |

Remove ReadIndex and the isolated leader answers reads from superseded state for 1.65 s. Remove CheckQuorum and it believes it leads forever. Majority voting alone stops neither.

The other half of the result is the client contract: a client pinned to the minority is **not silently lied to**. Writes and linearizable reads fail loudly; only an explicitly requested stale read succeeds, and it says so in the response body.

The one failed check is a genuine anomaly, but not the one the check was named after — it is a **lost update caused by load-balancer retries**, analysed in full as [Finding 1](#finding-1).

**Verdict: ⚠️ Pass on consistency and availability; ❌ fail on write-duplication.** 12 of 13 checks. The consensus layer behaved exactly as specified; the client protocol above it did not.

---

### Experiment 4: Cascading Failure (unresponsive peer)

**Hypothesis:** a peer that accepts connections but never answers is *worse* than a crashed one — every RPC costs the full deadline instead of failing instantly. The circuit breaker must convert that into a fast local rejection, keeping the failure from spreading to healthy nodes.

**Method**

```bash
docker pause distributed-config-node-1     # SIGSTOP: TCP accepts, nothing answers
# ... 20s under load ...
docker unpause distributed-config-node-1
```

This is deliberately harsher than a crash. A crashed peer's port is closed, so a connection is refused instantly. A frozen peer's socket is still live — the kernel completes the handshake from the listen backlog — so every caller waits out its timeout. This is the classic "gray failure", and it is what actually takes clusters down.

**Observations**

- Availability: **100%** — 873 requests during the fault, 0 errors.
- Circuit breaker: **51 trips**, **887 RPCs short-circuited** without touching the network. Each would otherwise have held a socket for the full 400 ms deadline.
- **Service-side write p99: 33.9 ms**, against a 29.1 ms baseline — the frozen peer did **not** propagate latency into the healthy write path.
- **Client-side write p99: 1012.8 ms.** The 30× gap is entirely outside the service.
- No leader change; no election storm.
- The resumed peer caught up in **567 ms**.

**Results**

| Phase | Requests | Errors | Availability | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| Baseline | 863 | 0 | 100% | 6.5 ms | 16.9 ms | 29.1 ms | 51.5 ms |
| Peer unresponsive | 873 | 0 | 100% | 5.2 ms | 1003 ms | 1011 ms | 1017 ms |
| After resume | 880 | 0 | 100% | 5.9 ms | 22.2 ms | 41.0 ms | 932 ms |

| Check | Expected | Measured | Result |
|---|---|---|---|
| Availability maintained | ≥ 99.9% | 100% | ✅ |
| Write p99 while the peer hangs | < 1500 ms | 1013 ms client / **33.9 ms service** | ✅ |
| Frozen peer did not propagate latency into the service | service p99 within 4× baseline | 33.9 ms vs 29.1 ms | ✅ |
| No leader change (no election storm) | unchanged | unchanged | ✅ |
| Peer caught up after resume | lag → 0 | 567 ms | ✅ |
| Replicas identical afterwards | one digest | `891ab779…` | ✅ |
| No acknowledged write lost | 0 missing | 0 | ✅ |
| Circuit breaker opened | not closed | half-open (51 trips) | ✅ |
| RPCs short-circuited instead of hanging | > 0 | **887** | ✅ |
| **Register never moved backwards** | 0 violations | **9 violations** | ❌ |

**Analysis.** The circuit breaker did its job precisely: `p50` during the fault was **5.2 ms — better than baseline**, because the leader stopped waiting on a peer that would never answer, and commit only needs a quorum. The service-side p99 barely moved. One frozen node did not become three degraded nodes.

But the `p50 5.2 ms / p99 1011 ms` shape is the signature of a *bimodal* failure, and the split between client-side and service-side latency locates it exactly: the service answers in 34 ms, and requests unlucky enough to be routed at the frozen node wait out nginx's 1 s read timeout before being retried elsewhere. **The remaining cascade is in the load balancer, not in the service** — see [Finding 3](#finding-3).

Every one of those 1-second waits is also an opportunity for the load balancer to retry a write, which is what produced the 9 lost updates ([Finding 1](#finding-1)).

**Verdict: ⚠️ Pass on cascade prevention; ❌ fail on write-duplication.** 9 of 10 checks. The breaker demonstrably prevented the cascade *inside* the service; the load balancer reintroduced a bounded one outside it.

---

### Experiment 5: Resource Exhaustion (memory)

**Hypothesis:** under heap pressure a node degrades gracefully rather than dying — it keeps voting, keeps serving reads, and gets out of the write path. A degraded *leader* hands leadership off first, so cluster write availability is preserved. If the container limit is then breached, the node is killed, restarted, and recovers from disk with no data loss.

**Method**

```bash
# Phase A: pressure on a FOLLOWER, in 12 MB steps until the heap crosses 80%
curl -XPOST localhost:8081/chaos/allocate -d '{"mb":12}'   # repeat

# Phase B: the same against the LEADER
curl -XPOST localhost:8082/chaos/allocate -d '{"mb":12}'   # repeat

# Phase C: hard container limit, then allocate past it
docker update --memory=128m --memory-swap=128m distributed-config-node-1
curl -XPOST localhost:8081/chaos/allocate -d '{"mb":32}'   # repeat
docker update --memory=512m --memory-swap=512m distributed-config-node-1
```

**Observations**

- **Phase A — degraded follower.** Entered `degraded` at heap ratio **0.869**. It kept its role as `follower` (still voting, still replicating), still served reads, and **still accepted writes by forwarding them to the leader** (`200`). Cluster availability: **100%**.
- **Phase B — degraded leader.** Transferred leadership away in **142 ms**. At the end of the phase the leader was a node reporting `normal` pressure. Availability **99.508%** (3 errors of 610, all `NOT_LEADER` in the handover window).
- **Phase C — hard limit.** The process terminated at the resource limit (`exit_code=0`, `restart_count` 0 → 1; V8 aborted on heap exhaustion before the cgroup OOM-killer fired) and was restarted by the `unless-stopped` policy. It rebuilt state from its own log and snapshot and caught up in **25 ms**. Availability during the phase: **100%**.
- Across all phases: **0** acknowledged writes lost of 1200 checks, **0** register violations, all digests identical.

**Results**

| Phase | Requests | Errors | Availability | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|---|
| Baseline | 841 | 0 | 100% | 7.3 ms | 29.0 ms | 199 ms | 409 ms |
| A: follower degraded | 702 | 0 | 100% | 6.0 ms | 17.6 ms | 70.3 ms | 232 ms |
| B: leader degraded | 610 | 3 | 99.508% | 7.6 ms | 95.1 ms | 163 ms | 276 ms |
| C: OOM kill and restart | 884 | 0 | 100% | 8.0 ms | 45.4 ms | 323 ms | 1248 ms |

| Check | Expected | Measured | Result |
|---|---|---|---|
| Follower entered graceful degradation | degraded/critical | degraded (heap 0.869) | ✅ |
| Degraded follower still accepts writes (forwards them) | 200 | 200 | ✅ |
| Degraded follower keeps participating in consensus | follower | follower | ✅ |
| Availability unaffected by a degraded follower | ≥ 99.9% | 100% | ✅ |
| Degraded leader handed leadership off | < 15 s | **142 ms** | ✅ |
| No degraded node leading at end of phase | leader reports normal | normal | ✅ |
| Availability preserved while the leader degraded | ≥ 99% | 99.508% | ✅ |
| Process terminated at the limit and restarted by policy | OOM or restart | exit 0, restarts 0→1 | ✅ |
| Node recovered its state and caught up | < 90 s | **25 ms** | ✅ |
| Replicas identical afterwards | one digest | `ea9eddf2…` | ✅ |
| No acknowledged write lost across all phases | 0 missing | 0 of 1200 | ✅ |
| Register never moved backwards | 0 violations | 0 | ✅ |

**Analysis.** This experiment found two real design defects, both fixed and re-tested — and neither would have surfaced in a single-fault test.

**Defect A: shedding writes before leader routing.** The first implementation rejected writes on *any* degraded node. But a follower only *forwards* a write, which is nearly free; the leader is the one that pays for a log entry, a durable append and a pending promise. With two of three nodes transiently degraded, **33% of cluster writes failed with `503 DEGRADED` while a perfectly healthy leader was available**. Moving the shed to *after* leader routing means only the node that would pay the cost declines. Result: 100% availability with a degraded follower.

**Defect B: edge-triggered leader stepdown.** The stepdown-on-degradation hook fired once, on entering degradation. That says nothing about a node that becomes leader *later* while still degraded — and a degraded leader makes the whole cluster unwritable, because every node forwards writes to it. Measured: **100% of writes failing**. Making the hook level-triggered — "a degraded node must not lead" as a standing condition, re-checked every second — fixed it. Result: 142 ms handoff and 99.5% availability.

The lesson generalises past this service: **a safety property that must hold continuously cannot be enforced by an edge-triggered handler.**

**Verdict: ✅ Pass** — 12 of 12 checks, after two defects were found, fixed and re-verified.

---

## Summary

| # | Experiment | Hypothesis | Result |
|---|---|---|---|
| 1 | Leader node failure | Auto-recovery < 10 s, no data loss | ✅ **Pass** — 1087 ms, 0 errors, 0 lost |
| 2 | Network partition (follower) | Availability maintained, auto re-sync | ✅ **Pass** — 100% available, 7 ms reconvergence |
| 3 | Network partition (leader) | Consistency maintained, no split brain | ⚠️ **Partial** — no split brain, no stale reads, but 2 lost updates |
| 4 | Cascading failure (frozen peer) | Circuit breaker prevents cascade | ⚠️ **Partial** — cascade prevented in-service (34 ms p99), but 9 lost updates and a 1 s LB tail |
| 5 | Resource exhaustion | Graceful degradation | ✅ **Pass** — after fixing 2 defects the experiment exposed |

**Scorecard against the stated hypothesis**

| Property | Result | Evidence |
|---|---|---|
| Survives any single node failure | ✅ | Experiments 1, 2, 4, 5 — 100% availability in all |
| Recovery from leader loss < 10 s | ✅ | 1087 ms measured; 1.6 s worst case across all runs |
| No acknowledged write lost (RPO = 0) | ✅ | 0 missing of 4800+ per-replica checks across 5 experiments |
| No stale linearizable read | ✅ | 0 in every experiment; the isolated leader correctly refused |
| Never two leaders in one term | ✅ | ~2400 role samples across 5 experiments; never observed |
| Replicas converge after every fault | ✅ | Identical digests after all 5 |
| Fails loudly when it cannot be consistent | ✅ | `503 NO_QUORUM` / `NO_LEADER`, stale reads explicitly labelled |
| **Client writes are not silently superseded** | ❌ | **11 lost updates across experiments 3 and 4** |

The consensus layer met every property it claimed. The gap is one layer up, in the client protocol.

---

## Findings and Recommendations

### Finding 1

**Load-balancer retries cause lost updates, because the service has no request deduplication.** — Severity: **High**. Experiments 3 and 4.

**What was measured.** In experiment 3 the register went from 148 → **140** and stayed at 140 on *all three* replicas. In experiment 4 the same pattern occurred 9 times. An independent audit — the store bumps a key's `version` on every applied write, so `version - (value + 1)` counts duplicate writes exactly — matched the anomaly count precisely, three times over:

| Experiment | Register violations | Duplicate writes measured | Client-side retries |
|---|---|---|---|
| 1 (no slow writes) | 0 | **0** | 0 |
| 3 (leader partition) | 2 | **2** | 0 |
| 4 (frozen peer) | 9 | **9** | 0 |

**Mechanism.** `register_write_retries: 0` in every case — the *client* never retried. nginx did. A write is routed at a node that has become slow (the frozen peer, or a partitioned leader); nginx's `proxy_read_timeout` fires at 1 s; nginx retries the same request on another upstream; that one commits and returns `200`. The client, seeing a single success, moves on to the next value. Meanwhile the **first** attempt's proposal is still pending, and commits *later* — writing an older value on top of newer ones. All replicas then faithfully agree on the stale value.

**What this is and is not.** Consensus behaved correctly throughout: replicas agreed, nothing committed was lost, and no read returned data a replica did not hold. This is a **lost update at the client-protocol layer** — the exact failure mode that at-least-once delivery plus retries produces when the state machine cannot recognise a replay.

**Remediation**, in order of preference:

1. **Client sessions with request deduplication (Raft §6.3).** `X-Request-Id` is already plumbed into the log entry; the state machine needs a `(clientId, requestId) → result` table so a replayed proposal returns the cached result instead of applying again. This is the correct fix and it makes the whole write path idempotent, not just this case.
2. **Compare-and-swap** — `If-Match: <version>` on `PUT`. The late duplicate fails its precondition and is rejected. Cheaper to build, and useful in its own right, but it pushes retry logic onto every client.
3. **Immediate mitigation:** stop the load balancer retrying mutating methods (`proxy_next_upstream off` for `PUT`/`DELETE`). This trades the anomaly for client-visible errors during a failover — which is only acceptable *once* clients can retry safely, i.e. after (1) or (2). Do not do this alone.

**This is the top-priority item arising from this work.** Until it is fixed, the service should be documented as providing linearizable *reads* and durable writes, but **not** exactly-once writes under retry.

### Finding 2

**Passive load-balancer health checking turned a 223 ms election into a multi-second outage.** — Severity: **High** (fixed during this work). Experiment 1, first run.

nginx counts every response listed in `proxy_next_upstream` towards `max_fails`, and cannot distinguish "this backend is broken" from "this backend correctly reported that the cluster has no leader right now". During an election *every* node answers `503` for a few hundred milliseconds. With `max_fails=2 fail_timeout=5s`, a single **223 ms** election ejected all three backends, and nginx then served `502 no live upstreams` for the whole 5 s window: **64 client errors from an event the cluster handled in under a quarter of a second.**

**Remediation applied,** in two parts:

1. **`max_fails=0`** — disable passive ejection entirely. With three backends and an application that self-routes writes, ejecting a backend is more dangerous than probing it.
2. **Remove the trigger at source:** a node with no known leader now **parks** the request for up to half the request budget instead of answering `503`. Elections stopped producing error bursts at all — experiment 1's final run recorded **zero** client errors.

**Recommendation going forward:** use a load balancer with *active* health checks (Envoy, HAProxy, nginx Plus) driven by `GET /ready`, which already returns `503` only while this node genuinely cannot serve. Active checks eject a broken backend without inferring health from application responses, which removes this class of coupling entirely.

### Finding 3

**A frozen node is invisible to connection-level health checks and costs a full read timeout per request.** — Severity: **Medium**. Experiment 4.

The service-side write p99 with a frozen peer was **33.9 ms**; the client-side p99 was **1012.8 ms**. The entire 30× gap is nginx waiting on the frozen node: its socket is still live, so the TCP handshake completes and nginx believes the backend is fine, then waits `proxy_read_timeout` for a response that never comes.

Reducing `proxy_read_timeout` from the 5 s default to **1 s** eliminated the resulting client errors (17 → 0, availability 97.8% → 100%), because the retry then completes inside the client's 3 s budget. But 1 s is still 30× the service's own p99, and it cannot go much lower without aborting legitimately slow requests — a parked request during an election can take ~1.5 s.

**Recommendation:** this is the same remedy as Finding 2 — **active health checks against `/ready`**. A frozen node fails an active probe within a couple of intervals and leaves the pool, so no client request ever waits on it. Passive checking fundamentally cannot detect a gray failure, because from the connection's point of view nothing is wrong. Until then, keep `proxy_read_timeout` at 1 s and treat the ~1 s tail during a freeze as a known, bounded cost.

### Finding 4

**Snapshot compaction raced log appends and corrupted the log.** — Severity: **Critical** (fixed during this work). Experiment 5.

Under repeated restarts with compaction firing, a node came back with a **gap in its log** — `expected index 4364, found 4365` — and refused to start, entering a crash loop. Root cause: appends and whole-file rewrites (compaction, follower truncation) ran independently, so a rewrite swapped the file out from under an append that was still queued.

**Remediation applied:**
- All log-file mutations now go through a **single ordered queue**; consecutive appends are still coalesced into one write + fsync, but a rewrite always executes alone.
- A rewrite samples the log **at execution time**, not at request time, so it cannot miss an append queued ahead of it.
- An append **skips indices a rewrite has already written**, making an append enqueued *after* a rewrite idempotent rather than a duplicate.
- Snapshots are now **fsynced** before the log is truncated. Previously the snapshot was written with `writeFile` and no sync, so a crash between snapshot and truncation could lose the only copy of that data.
- A damaged log is **repaired rather than fatal**: it is truncated at the first torn or discontinuous record and the repair is logged at `error`. Truncating is safe — anything genuinely committed exists on a majority, and the leader back-fills — and it converts a crash loop that needs an operator into self-healing.
- Five regression tests cover the race and each corruption shape.

**Recommendation:** treat "which component may mutate this file, and in what order" as an explicit invariant with a test, not an emergent property. This bug was only reachable by combining load, compaction and restarts — no single-fault test would have found it.

### Finding 5

**The graceful shutdown path was slower than a crash.** — Severity: **Medium** (fixed during this work). Failover Scenario 3.

`SIGTERM` originally drained the client listener *first* and handed off leadership *second*, so the handover waited behind the connection drain: **2016 ms**, against **1087 ms** for an unplanned kill. A rolling deploy was therefore worse for clients than a hard failure.

**Remediation applied:** hand off leadership first, then drain, then stop consensus. Safe precisely because any node can serve clients — once this node is a follower it forwards writes to its successor. Measured: **153 ms**, a **13× improvement**, with zero client errors.

**Recommendation:** for any leader-based system, order shutdown by *what the cluster needs* (give up the special role) before *what the process needs* (stop accepting work). And measure the planned path against the unplanned one — if graceful is not faster, it is not graceful.

### Finding 6

**Write-latency SLO is unvalidated on this platform.** — Severity: **Low** (monitoring/target issue, not a defect).

Four identical baseline runs produced write p99 between 42 ms and 107 ms, one of them breaching the 100 ms SLO with no fault injected. p50 and read percentiles were stable, so the variance is fsync on the Docker Desktop virtiofs volume.

**Recommendation:** re-derive the write SLO against production storage before committing to it; add `raft_log_last_index - raft_persisted_index` to the latency triage path (it is already exposed as `persisted_index` on `/status` and is the fastest way to tell "disk is behind" from "consensus is slow"); and consider a separate, looser latency objective for declared degraded states, which is what this report used for fault windows.

---

## Lessons Learned

**1. Test the test harness. Two of the three "consistency violations" this suite reported were bugs in the checker.** The first monotonicity check compared every read against a running maximum — which flags perfectly legal histories, because linearizability does not order *concurrent* operations. It only ever "failed" inside fault windows, where latencies spread out and overlap becomes common. That signature — a check that fails exactly when timing gets interesting — is the tell for a checker bug rather than a system bug. The checker now compares each read only against reads that *completed before it started*, and has 8 unit tests of its own, including the false-positive case. A second harness bug (the writer advancing its value after an unknown outcome, breaking its own single-writer precondition) produced another false positive. **A consistency checker is a piece of distributed-systems code and deserves the same scrutiny as the system.**

**2. Measure inside and outside the service; the gap is the finding.** Recording both the client-side p99 and the service-side p99 from Prometheus turned three vague "latency is bad under fault" observations into three specific, actionable findings. Experiment 4's 34 ms service-side against 1013 ms client-side said immediately that the circuit breaker had worked and the load balancer had not. Without both numbers I would have spent the time tuning consensus timeouts, which were never the problem.

**3. Compound faults find bugs that single faults cannot.** The log-corruption bug (Finding 4) needed load *and* compaction *and* restarts simultaneously. The degradation bugs (Experiment 5) needed a node to be degraded *and then* become leader. Neither is reachable by a test that injects one fault into an idle system. Chaos engineering earns its keep exactly here.

**4. A safety property that must hold continuously cannot be enforced by an edge-triggered handler.** "A degraded node must not lead" fired once, on entering degradation, and was silently violated by any node that became leader afterwards. The cost was 100% write unavailability. Level-triggered checks for standing invariants; edge-triggered only for one-shot work.

**5. Availability mechanisms and correctness mechanisms can be in direct conflict.** The load-balancer retry that took experiment 1 from 64 client errors to zero is the same mechanism that causes the lost updates in Finding 1. Retrying is how you get availability from an unreliable path; deduplication is what makes retrying safe. **You cannot adopt the first without the second** — and it took a chaos experiment to make that trade-off concrete rather than theoretical.

**6. Refusing service is a feature, and it needs to be legible.** The most reassuring results in this suite are the refusals: the isolated leader answering `503` to a linearizable read, the minority's write returning `404` after healing. What makes them useful rather than merely correct is that each carries a specific code (`NO_LEADER`, `NO_QUORUM`, `DEGRADED`) and that stale reads are explicitly labelled `"consistency":"stale"`. A client can tell "retry me" from "you asked the wrong node" from "I am guessing". Generic `500`s would have made all five experiments much harder to interpret — and the runbook's triage table, which maps every code to a diagnosis, would not exist.

**7. Failure detection dominates recovery; the election is noise.** 981 ms to notice, 106 ms to elect. Every attempt to make failover faster is really an attempt to shorten detection, and detection is bounded below by how much heartbeat jitter you can tolerate before you start having spurious elections. Knowing this stops you optimising the wrong half.

---

## Reproducing

```bash
cd chanuka-month6-prototype/distributed-config
docker compose up -d --build

node scripts/verify-data.ts          # 10 cross-node consistency checks
node scripts/load.ts --duration 60   # steady state; exits non-zero on SLO breach
node scripts/chaos.ts                # all 5 experiments, ~6 min
node scripts/chaos.ts 1 3            # a subset
node scripts/failover-demo.ts        # planned-failover scenarios
```

Results are written to `results/`: `experiment-<n>.json` (phases, checks, measurements, log evidence), `chaos-results.json`, `chaos-summary.md`.

Watch it happen live: **Grafana** `http://localhost:3000/d/distributed-config` — the "Role by node" panel renders a failover directly. **Prometheus** `http://localhost:9090` — 19 alert rules in 4 groups, each cross-referenced to a runbook section.
