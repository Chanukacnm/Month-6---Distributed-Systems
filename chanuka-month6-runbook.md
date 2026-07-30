# SRE Runbook: Distributed Config Service

> **Audience:** on-call engineers. Assumes no prior knowledge of Raft.
> **Scope:** the `distributed-config` service — a strongly consistent, replicated key/value store for application configuration.
> **Companion documents:** [chanuka-month6-failover.md](chanuka-month6-failover.md) (architecture and failover mechanics), [chanuka-month6-chaos.md](chanuka-month6-chaos.md) (measured failure behaviour).

---

## 1. Service Overview

| Field | Value |
|---|---|
| **Service name** | `distributed-config` |
| **Purpose** | Strongly consistent configuration key/value store. Reads must never return a value older than a completed write. |
| **Team** | Platform Engineering |
| **Repository** | `chanuka-month6-prototype/distributed-config` |
| **Tier** | Tier 1 — application startup and feature flags depend on it |
| **Runtime** | Node.js 22 (no runtime dependencies), 3-node Raft cluster in Docker |
| **Client entry point** | `http://<lb-host>:8080` (nginx, round-robin over all 3 nodes) |
| **Per-node admin ports** | `node-1: 8081`, `node-2: 8082`, `node-3: 8083` |
| **Dashboards** | Grafana `http://<grafana-host>:3000/d/distributed-config` |
| **Metrics** | Prometheus `http://<prometheus-host>:9090` |
| **Alert routing** | PagerDuty service `distributed-config` → `#platform-oncall` |
| **On-call rotation** | Platform Engineering weekly primary/secondary, handover Mondays 10:00 |
| **Escalation** | 1. Primary on-call → 2. Secondary on-call (15 min no-ack) → 3. Platform Lead (P1 only, 30 min) → 4. Head of Infrastructure (data loss or >1h outage) |

> Replace the `<...>` placeholders and the PagerDuty/Slack names with your organisation's real values before publishing this runbook.

### What this service guarantees

| Guarantee | Meaning | Bound |
|---|---|---|
| **Linearizable writes** | A `2xx` on `PUT` means the value is committed on a majority and survives the loss of any single node. | RPO = 0 for one node loss |
| **Linearizable reads** | A default `GET` never returns a value older than any write that completed before the read started. | Served only by the leader, via ReadIndex |
| **Stale reads (opt-in)** | `GET ...?consistency=stale` is served locally and may be behind. Always labelled `"consistency":"stale"` in the response. | Unbounded staleness |
| **Availability** | Survives any 1 of 3 nodes failing. Does **not** survive 2 of 3. | Quorum = 2 |

### What it does not guarantee

- **No multi-key transactions.** Each `PUT`/`DELETE` is atomic on its own; there is no way to change two keys atomically.
- **No availability below quorum.** With 2 of 3 nodes down, writes and linearizable reads correctly return `503`. This is by design — see [Issue 5](#issue-5-quorum-loss).
- **No cross-region replication.** All three members are assumed to be within a single low-latency failure domain.

---

## 2. Architecture Quick Reference

```
                        ┌──────────────┐
                        │   Clients    │
                        └──────┬───────┘
                               │ HTTP :8080
                        ┌──────▼───────┐
                        │ nginx (lb)   │  round-robin, retries 5xx elsewhere
                        └──────┬───────┘
          ┌────────────────────┼────────────────────┐
          │                    │                    │
   ┌──────▼──────┐      ┌──────▼──────┐      ┌──────▼──────┐
   │   node-1    │      │   node-2    │      │   node-3    │
   │  :8080 api  │      │  :8080 api  │      │  :8080 api  │
   │  :9080 raft │      │  :9080 raft │      │  :9080 raft │
   │  (LEADER)   │      │ (follower)  │      │ (follower)  │
   └──────┬──────┘      └──────┬──────┘      └──────┬──────┘
          │   AppendEntries    │                    │
          ├────────────────────┴────────────────────┤
          │      Raft: term, log, commit index      │
          └─────────────────────────────────────────┘
                    each node: /data/log.jsonl
                               /data/meta.json
                               /data/snapshot.json
```

**Three facts that explain most incidents:**

1. **Only the leader can commit.** Any node accepts any request; writes and linearizable reads are forwarded internally to the current leader. If there is no leader, writes fail with `503 NO_LEADER`.
2. **Commit requires a majority (2 of 3).** One node down is invisible to clients. Two nodes down means no writes, by design, to prevent split brain.
3. **Failure detection is timer-based.** A follower that hears nothing from the leader for a randomised 800–1600 ms starts an election. Anything that delays heartbeats — CPU starvation, network latency, a stop-the-world pause — looks exactly like a dead leader.

### Key timings (from `node/config.yaml`)

| Parameter | Value | Why it matters |
|---|---|---|
| `heartbeatIntervalMs` | 150 ms | Leader → follower keepalive |
| `electionTimeoutMinMs` / `MaxMs` | 800 / 1600 ms | Upper bound on failure detection |
| `rpcTimeoutMs` | 400 ms | Per-RPC deadline |
| `checkQuorumTimeoutMs` | 1600 ms | A leader that cannot reach a majority steps down after this |
| `snapshotThresholdEntries` | 1000 | Log compaction trigger |
| Circuit breaker | 5 failures → open 1000 ms | Stops a dead peer consuming sockets on healthy nodes |

Invariant enforced at boot: `rpcTimeout < electionTimeoutMin` and `electionTimeoutMin ≥ 3 × heartbeatInterval`. A config that breaks these **fails to start** rather than producing an unstable cluster.

---

## 3. SLOs and Error Budget

| SLI | Definition | SLO | Error budget (30 d) |
|---|---|---|---|
| **Availability** | Non-5xx client responses ÷ all client responses | 99.9% | 43.2 minutes |
| **Write latency P99** | `PUT /config/*` p99, measured at the load balancer | < 100 ms | 0.1% of writes may exceed |
| **Read latency P99** | `GET /config/*` p99 (linearizable) | < 50 ms | 0.1% of reads may exceed |
| **Data durability** | Acknowledged writes still readable | 99.999% | 0.001% |
| **Failover time** | Leader crash → new leader serving writes | < 10 s (p100) | 2 events / 30 d may exceed |

Recording rules for the first three live in `prometheus/alerts.yml` as
`config:availability:ratio_rate5m`, `config:write_latency:p99_5m`, `config:read_latency:p99_5m`.

**Measured baseline** (3-node Docker cluster, 20 writes/s + 40 linearizable reads/s):

| Run | Write p50 | Write p99 | Read p50 | Read p99 | Availability | Stale reads | Lost writes |
|---|---|---|---|---|---|---|---|
| 60 s | 10.8 ms | 42.0 ms | 5.1 ms | 19.5 ms | 100% | 0 | 0 |
| 45 s | 12.9 ms | 54.7 ms | 5.4 ms | 23.1 ms | 100% | 0 | 0 |
| 45 s | 12.3 ms | **106.8 ms** | 6.0 ms | 23.7 ms | 100% | 0 | 0 |
| 45 s | 12.1 ms | 78.3 ms | 5.9 ms | 26.8 ms | 100% | 0 | 0 |

Reproduce with `node scripts/load.ts --duration 60`.

**Read the write p99 with care on this platform.** All four runs are the same code on the same cluster; the write p99 varies by 2.5x (42 → 107 ms) while p50 and both read percentiles barely move. A write costs one fsync and a read costs none, so the variance is fsync latency on the Docker Desktop (WSL2 / virtiofs) volume, not consensus. Two consequences:

1. The 100 ms write SLO is **marginal on a developer machine** — one run breached it with no fault injected at all. Re-derive the target against production storage before committing to it.
2. When triaging a latency alert, check `last_log_index - persisted_index` first ([Issue 7](#issue-7-latency-regression)). On this platform, storage is the answer far more often than consensus is.

### Error budget policy

| Budget consumed | Action |
|---|---|
| < 50% | Normal feature work. |
| 50–75% | Reliability items get priority in the next sprint. |
| 75–100% | Feature freeze on this service; only reliability and bug work ships. |
| > 100% | Incident review with the Platform Lead. No config-service deploys until the budget recovers. |

**Budget accounting note.** A leader election costs roughly 0.2–1.5 s of write unavailability. At 99.9% (43.2 min/30 d) the service can absorb well over a thousand elections a month, so *elections are not the risk to the budget* — sustained quorum loss is. One 10-minute quorum outage burns 23% of the monthly budget.

---

## 4. Monitoring

### 4.1 Dashboards

| Dashboard | URL | Use it for |
|---|---|---|
| Cluster Overview | `http://<grafana-host>:3000/d/distributed-config` | First stop for any alert. Leader, term, healthy members, SLIs. |
| Consensus row | same dashboard, "Consensus" | Role timeline per node, election attempts/min, leader changes/h |
| Replication row | same dashboard, "Replication" | Per-follower lag in entries and seconds, commit vs applied index, breaker state |
| Client SLIs row | same dashboard, "Client SLIs" | Request rate by status, p99 vs SLO, availability, heap/degradation |

### 4.2 Key metrics

| Metric | Normal | Warning | Critical | Meaning |
|---|---|---|---|---|
| `raft_healthy_members` | 3 | 2 | < 2 | Reachable members including self. Below 2 = no quorum. |
| `sum(raft_is_leader)` | 1 | 0 (brief) | 0 sustained, or > 1 | Number of nodes claiming leadership. |
| `raft_leader_changes_total` (1 h) | < 2 | 2–5 | > 5 | Leader churn. |
| `raft_replication_lag_entries` | < 10 | 10–100 | > 100 | Entries a follower trails the leader by. |
| `raft_replication_lag_seconds` | < 0.1 | 0.1–0.5 | > 0.5 | Time since last successful contact with a peer. This *is* the failure detector. |
| `raft_current_term` | slowly increasing | +5/h | +20/h | Every increment is an election attempt. |
| `config:availability:ratio_rate5m` | 1.0 | < 0.999 | < 0.99 | Client-visible availability. |
| `config:write_latency:p99_5m` | < 0.05 | 0.05–0.1 | > 0.1 | Write p99 in seconds. |
| `circuit_breaker_state` | 0 (closed) | 1 (half-open) | 2 (open) | Open means a peer is unreachable from this node. |
| `node_degraded_mode` | 0 | 1 (writes shed) | 2 (scans shed too) | Memory-pressure degradation level. |
| `raft_log_last_index - raft_snapshot_last_index` | < 1000 | 1000–10000 | > 10000 | Uncompacted log length. Drives restart time. |
| `raft_commit_index - raft_last_applied` | 0 | > 0 briefly | > 0 sustained | State machine falling behind the log. |

### 4.3 Alerts

All alerts are defined in `prometheus/alerts.yml` and carry a `runbook` annotation pointing at the section below.

| Alert | Severity | Fires when | Response |
|---|---|---|---|
| `NoLeaderElected` | **P1** | `max(raft_is_leader) == 0` for 15 s | [Issue 1](#issue-1-leader-not-elected) |
| `QuorumLost` | **P1** | `raft_quorum_available == 0` for 10 s | [Issue 5](#issue-5-quorum-loss) |
| `MultipleLeaders` | **P1** | `sum(raft_is_leader) > 1` for 10 s | [Issue 3](#issue-3-split-brain) |
| `LeaderFlapping` | **P1** | > 5 leader changes in 1 h, for 5 m | [Issue 1](#issue-1-leader-not-elected) |
| `CommitStalled` | **P1** | Writes arriving, nothing committing, 2 m | [Issue 5](#issue-5-quorum-loss) |
| `ErrorRateHigh` | **P1** | Availability SLI < 99% for 2 m | [Issue 6](#issue-6-elevated-error-rate) |
| `NodeDown` | **P2** | `up == 0` for 15 s | [Issue 4](#issue-4-node-down) |
| `ElectionStorm` | **P2** | > 6 election attempts/min for 2 m | [Issue 1](#issue-1-leader-not-elected) |
| `ReplicationLagEntriesHigh` | **P2** | lag > 100 entries for 1 m | [Issue 2](#issue-2-replication-lag) |
| `ReplicationLagSecondsHigh` | **P2** | no peer contact > 500 ms for 1 m | [Issue 2](#issue-2-replication-lag) |
| `WriteLatencyP99High` | **P2** | write p99 > 100 ms for 5 m | [Issue 7](#issue-7-latency-regression) |
| `ReadLatencyP99High` | **P2** | read p99 > 50 ms for 5 m | [Issue 7](#issue-7-latency-regression) |
| `NodeDegraded` | **P2** | `node_degraded_mode >= 1` for 1 m | [Issue 8](#issue-8-memory-pressure--degraded-mode) |
| `LoadShedding` | **P2** | requests shed by the bulkhead, 1 m | [Issue 6](#issue-6-elevated-error-rate) |
| `CircuitBreakerOpen` | **P3** | breaker open for 30 s | [Issue 4](#issue-4-node-down) — expected while a peer is down |
| `LogGrowthUnbounded` | **P3** | > 10000 uncompacted entries for 10 m | [Issue 10](#issue-10-snapshot--compaction-failure) |

**Deliberately not alerted on:** a single `NodeDown` is P2, not P1. One node down has zero client impact; paging someone at 03:00 for it burns goodwill. What *is* P1 is anything that threatens the second failure.

---

## 5. Incident Response

### 5.1 Triage checklist (first 3 minutes)

Run this first, always. It answers "is this a consensus problem, a capacity problem, or a client problem?"

```bash
# 1. One command, whole-cluster picture. This is the single most useful check.
node scripts/verify-data.ts

# 2. Per-node state if the above reports a problem.
for port in 8081 8082 8083; do
  echo "=== :$port ==="
  curl -s "http://localhost:$port/status" | jq '{node, role, term, leader, healthy,
    commit_index, last_applied, persisted_index, healthy_members, quorum_available,
    degradation: .degradation.level, breakers: .circuit_breakers}'
done

# 3. Is it client-visible?
curl -s http://localhost:9090/api/v1/query \
  --data-urlencode 'query=config:availability:ratio_rate5m' | jq '.data.result[0].value[1]'

# 4. Recent consensus events (all nodes).
docker compose logs --since 10m | grep -E 'became leader|became follower|campaigning|lost contact with quorum|circuit breaker|degraded'
```

- [ ] All three nodes answer `/status`
- [ ] Exactly one node reports `"role":"leader"`, and all three agree on `leader`
- [ ] All three report the same `term`
- [ ] All three report the same `state.digest` and `last_applied`
- [ ] `quorum_available: true` on the leader
- [ ] `replication lag` below 10 entries for every follower
- [ ] No node in `degradation.level != "normal"`
- [ ] Check for a recent deploy: `docker compose images` and your deploy log
- [ ] Check the host: `docker stats --no-stream`, `df -h`

### 5.2 Decision tree

```
Is there exactly one leader?
├── No, zero leaders ──── Are ≥2 nodes reachable?
│                         ├── Yes → Issue 1 (Leader Not Elected)
│                         └── No  → Issue 5 (Quorum Loss)   ← P1, data at risk
├── No, two+ leaders ──── Issue 3 (Split Brain)             ← P1, safety violation
└── Yes ───────────────── Are clients erroring?
                          ├── Yes, 503 ──→ Issue 5 or 6
                          ├── Yes, slow ─→ Issue 7
                          └── No ────────→ Are all replicas in sync?
                                           ├── No  → Issue 2 (Replication Lag)
                                           └── Yes → Issue 4 (Node Down) or no incident
```

---

## 6. Common Issues

### Issue 1: Leader Not Elected

**Symptoms**
- Writes fail with `503` and `{"code":"NO_LEADER"}`
- `/status` shows `"leader": null` on every node, roles cycling `follower` → `candidate`
- `raft_current_term` climbing steadily
- Alerts: `NoLeaderElected`, `ElectionStorm`, `LeaderFlapping`

**Why this happens.** Elections are timer-driven. A cluster fails to *settle* on a leader when either (a) fewer than 2 nodes can exchange RPCs, or (b) nodes keep timing out mid-election, so no candidate ever collects 2 votes before the next timeout fires.

**Note on severity.** A single election is not an incident. Requests that arrive with no leader known are *parked* for up to ~1.5 s waiting for one, so a normal ~1 s election is invisible to clients. Seeing `503 NO_LEADER` at all means the election has been running longer than that.

**Diagnosis**

```bash
# Who thinks what, and are terms moving?
for port in 8081 8082 8083; do
  echo -n ":$port  "
  curl -s "http://localhost:$port/status" | jq -c '{node, role, term, voted_for, leader,
    last_leader_contact_ms_ago, healthy_members}'
done
sleep 3
echo "--- 3s later, are terms climbing? ---"
for port in 8081 8082 8083; do
  curl -s "http://localhost:$port/status" | jq -c '{node, role, term}'
done

# Election history on one node.
docker logs distributed-config-node-1 --since 15m | grep -iE 'election|campaign|vote|became'

# Can the nodes actually reach each other on the Raft port?
for src in 1 2 3; do for dst in 1 2 3; do
  [ $src = $dst ] && continue
  echo -n "node-$src -> node-$dst: "
  docker exec distributed-config-node-$src \
    node -e "fetch('http://node-$dst:9080/raft/health').then(r=>console.log(r.status)).catch(e=>console.log('FAIL',e.message))"
done; done

# Clock skew — Raft does not depend on wall clocks for safety, but large skew
# makes log timestamps and your own timeline analysis useless.
for c in 1 2 3; do docker exec distributed-config-node-$c date -u +%s.%N; done
```

**Resolution — work down this list, stop when writes recover**

1. **Confirm quorum is even possible.** If fewer than 2 nodes are up, this is [Issue 5](#issue-5-quorum-loss); stop here.
2. **Check peer connectivity** with the loop above. A one-way network break is the classic cause: node A can reach B but not vice versa, so votes are requested but responses never arrive. Fix the network path or the security group.
3. **Look for resource starvation.** `docker stats --no-stream`. A node pinned at 100% CPU cannot answer a `RequestVote` inside the 400 ms RPC deadline, so every election times out. Raise the CPU limit or reduce load:
   ```bash
   docker update --cpus=2 distributed-config-node-1
   ```
4. **Force a decisive election.** If the cluster is healthy but indecisive (terms climbing, no winner), nominate the most up-to-date node explicitly. `POST /election/trigger` bypasses pre-vote and campaigns immediately:
   ```bash
   # Pick the node with the highest last_log_index — it is eligible to win.
   for port in 8081 8082 8083; do curl -s "http://localhost:$port/status" | jq -c '{node,last_log_index}'; done
   curl -s -XPOST http://localhost:8082/election/trigger | jq
   ```
5. **Restart the least-caught-up node** (never the most caught-up one — it may be the only member that can legally become leader):
   ```bash
   docker compose restart node-3
   ```
6. **If terms are enormous** (thousands) the cluster has been flapping for a long time. Widen the timing to fit the actual network, then roll one node at a time:
   ```bash
   ELECTION_TIMEOUT_MIN_MS=2000 ELECTION_TIMEOUT_MAX_MS=4000 \
     docker compose up -d --force-recreate node-3
   ```
7. **Last resort — quorum loss recovery.** Only if 2+ nodes are unrecoverable: see [Issue 5](#issue-5-quorum-loss) step 4.

**Verification**

```bash
node scripts/verify-data.ts && node scripts/load.ts --duration 30
```

**Prevention**
- Keep `electionTimeoutMin ≥ 3 × heartbeatInterval` (enforced at boot) and ≥ 10 × the p99 inter-node RTT.
- Alert on `ElectionStorm` before it becomes `NoLeaderElected`.
- Give nodes CPU reservations; consensus is latency-sensitive, not throughput-sensitive.
- Pre-vote is enabled (`PRE_VOTE=true`) — do not disable it. It stops a rejoining node forcing an election on a healthy cluster.

---

### Issue 2: Replication Lag

**Symptoms**
- `raft_replication_lag_entries` or `..._seconds` elevated for one follower
- Stale reads (only if clients explicitly request `consistency=stale`)
- Alerts: `ReplicationLagEntriesHigh`, `ReplicationLagSecondsHigh`

**Impact.** A lagging follower does **not** affect linearizable reads or writes — those only need the leader plus one healthy follower. The real cost is **fault tolerance**: a follower far behind cannot be promoted quickly, so you are effectively running with a degraded replica.

**Diagnosis**

```bash
# Leader's view of every follower.
curl -s http://localhost:8081/admin/replication-status | jq

# Is the follower's disk or state machine the bottleneck?
#   last_log_index > persisted_index  → fsync is behind (disk)
#   commit_index   > last_applied     → apply loop is behind (CPU)
curl -s http://localhost:8083/status | jq '{last_log_index, persisted_index, commit_index, last_applied}'

# Is it the network or the peer?
curl -s http://localhost:8081/status | jq '.circuit_breakers'
docker logs distributed-config-node-3 --since 10m | grep -iE 'replication|append|snapshot|fsync'

# Host-level check on the lagging node.
docker stats --no-stream distributed-config-node-3
docker exec distributed-config-node-3 df -h /data
```

**Resolution**

1. **Disk-bound** (`persisted_index` trailing `last_log_index`): the volume cannot keep up with fsync. Move `/data` to faster storage. As a **temporary, explicitly-accepted-risk** measure you may disable fsync on that node only — it then risks losing recent entries on an unclean shutdown:
   ```bash
   RAFT_FSYNC=false docker compose up -d --force-recreate node-3
   ```
2. **Network-bound** (breaker open/half-open, `lag_seconds` high): fix the path. Raise `MAX_ENTRIES_PER_APPEND` to amortise round trips on a high-latency link:
   ```bash
   MAX_ENTRIES_PER_APPEND=1024 docker compose up -d --force-recreate node-3
   ```
3. **Write throughput exceeds capacity**: check `rate(config_proposals_total[5m])` against the baseline. Reduce client write rate or scale vertically — this service scales writes *only* vertically, because every write goes through one leader.
4. **Hopelessly behind** (lag > snapshot threshold): let it re-sync from a snapshot. Faster than replaying the log:
   ```bash
   curl -s -XPOST http://localhost:8083/admin/resync | jq
   # The leader detects the gap and ships a snapshot automatically.
   watch -n1 'curl -s http://localhost:8081/admin/replication-status | jq ".followers"'
   ```

**Verification:** lag returns below 10 entries and `verify-data.ts` reports identical digests.

**Prevention:** homogeneous disks across members; alert on lag *before* it crosses the snapshot threshold; keep `raft_log_last_index - raft_snapshot_last_index` bounded.

---

### Issue 3: Split Brain

**Symptoms**
- More than one node reports `"role":"leader"`
- Alert: `MultipleLeaders`

**Read this first.** Raft makes two leaders **in the same term** impossible: a leader needs votes from a majority, and each node votes at most once per term. So there are only two possibilities:

| Observation | Meaning | Action |
|---|---|---|
| Two leaders, **different terms** | Normal and transient. The lower-term node is a deposed leader that has not yet learned about the new term. It cannot commit anything — its `AppendEntries` are rejected. | None. Confirm it resolves within one election timeout (~1.6 s). |
| Two leaders, **same term** | A genuine safety violation — a bug, or persistent state (`meta.json`) was cloned between nodes. | Escalate to Platform Lead immediately. Preserve evidence. |

**Diagnosis**

```bash
# The only question that matters: same term or different?
for port in 8081 8082 8083; do
  curl -s "http://localhost:$port/status" | jq -c '{node, role, term, leader, commit_index}'
done

# Have the replicas actually diverged?
for port in 8081 8082 8083; do
  curl -s "http://localhost:$port/status" | jq -c '{node, digest: .state.digest, keys: .state.keys, last_applied}'
done

# Cloned identity check — a duplicated data volume is the usual root cause of a
# real same-term violation.
for c in 1 2 3; do
  echo -n "node-$c meta: "; docker exec distributed-config-node-$c cat /data/meta.json; echo
done
```

**Resolution — different terms (the common case)**

Do nothing for one election timeout, then re-check. If the stale leader persists, it is partitioned; treat as [Issue 4](#issue-4-node-down) / fix the network. To force it back into line:

```bash
curl -s -XPOST http://localhost:8083/admin/become-follower | jq
```

**Resolution — same term (real violation)**

1. **Freeze writes.** Point clients away or stop the load balancer: `docker compose stop lb`.
2. **Identify the authoritative side** — the partition containing a majority of members, and the highest `commit_index`.
3. **Capture evidence before changing anything.** This is a safety bug; the artefacts are the only way to root-cause it:
   ```bash
   mkdir -p incident-$(date +%s) && cd incident-$_
   for c in 1 2 3; do
     docker logs distributed-config-node-$c > node-$c.log 2>&1
     docker cp distributed-config-node-$c:/data ./node-$c-data
     curl -s "http://localhost:808$c/status" > node-$c-status.json
     curl -s "http://localhost:808$c/admin/log?limit=1000" > node-$c-log.json
   done
   ```
4. **Demote the minority node and force a re-sync from the authoritative state:**
   ```bash
   curl -s -XPOST http://localhost:8083/admin/become-follower | jq
   curl -s -XPOST http://localhost:8083/admin/resync | jq
   ```
5. **Verify** before unfreezing:
   ```bash
   node scripts/verify-data.ts   # must be 10/10
   docker compose start lb
   ```
6. **Post-mortem is mandatory** for a same-term violation.

**Prevention**
- Never clone a data volume between members. `/data` contains the node's vote history; two members with the same `meta.json` can double-vote. Provision empty volumes and let Raft replicate.
- Never run two containers with the same `NODE_ID`.
- Keep `CHECK_QUORUM_TIMEOUT_MS ≥ ELECTION_TIMEOUT_MAX_MS` so a partitioned leader steps down rather than lingering.

---

### Issue 4: Node Down

**Symptoms**
- `up == 0` for one target; `raft_healthy_members` = 2
- `circuit_breaker_state` = 2 (open) on the surviving nodes
- Alerts: `NodeDown` (P2), `CircuitBreakerOpen` (P3)

**Impact.** None for clients — verified by chaos experiment 1: 100% availability and write p99 within SLO while running on 2 of 3 nodes. **But fault tolerance is now zero.** Treat the second failure as imminent.

**Diagnosis**

```bash
docker compose ps
docker inspect distributed-config-node-2 \
  --format '{{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} restarts={{.RestartCount}}'
docker logs distributed-config-node-2 --tail 100

# Was it the host, not the service?
df -h; free -m; docker stats --no-stream
```

**Resolution**

1. **`oom=true`** → [Issue 8](#issue-8-memory-pressure--degraded-mode).
2. **Disk full** (`ENOSPC` in the logs) → free space or grow the volume, then compact:
   ```bash
   docker exec distributed-config-node-2 df -h /data
   curl -s -XPOST http://localhost:8081/admin/snapshot > /dev/null   # compact on the leader
   ```
3. **Damaged log** → the node repairs itself. On startup it truncates the log at the first torn or discontinuous record and logs the repair at `error` level; the leader then back-fills from the truncation point. Confirm it happened and that the node caught up:
   ```bash
   docker logs distributed-config-node-2 --since 10m | grep 'repaired damaged log'
   curl -s http://localhost:8081/admin/replication-status | jq '.followers'
   ```
   Only if the node still cannot start (for example `meta.json` is unreadable) wipe its state and let it re-replicate — the other two hold the data:
   ```bash
   docker compose stop node-2
   docker run --rm -v distributed-config_node2-data:/data alpine sh -c 'rm -f /data/*'
   docker compose start node-2
   ```
   A repair is not routine. File a bug with the log line: it means this node lost records it had previously acknowledged.
4. **Otherwise just restart:**
   ```bash
   docker compose start node-2     # or: docker compose up -d --force-recreate node-2
   ```
5. **Watch it rejoin.** Catch-up is automatic — either by log replay or, if it is past the snapshot boundary, by `InstallSnapshot`:
   ```bash
   watch -n1 'curl -s http://localhost:8081/admin/replication-status | jq ".followers"'
   ```

**Verification:** `node scripts/verify-data.ts` → 10/10, `raft_healthy_members` back to 3, breaker back to `closed`.

**Prevention:** `restart: unless-stopped` is set on all three services; anti-affinity across hosts in a real deployment; alert on disk usage at 70%.

---

### Issue 5: Quorum Loss

> **P1. This is the outage that matters. Writes are down and the cluster cannot heal itself.**

**Symptoms**
- 2 or 3 nodes unreachable; `raft_quorum_available == 0`
- All writes and linearizable reads return `503` (`NO_QUORUM`, `NO_LEADER`, or `TIMEOUT`)
- `raft_is_leader` is 0 everywhere; the last leader stepped down via CheckQuorum
- Alerts: `QuorumLost`, `NoLeaderElected`, `CommitStalled`

**The service is behaving correctly.** Refusing writes without a majority is what prevents two partitions from accepting conflicting values. Do not try to "force" a write.

**What still works:** stale reads on any surviving node. Tell dependent teams:

```bash
curl -s 'http://localhost:8083/config/<key>?consistency=stale' | jq
```

**Diagnosis**

```bash
docker compose ps
for port in 8081 8082 8083; do
  echo -n ":$port "; curl -s -m 2 "http://localhost:$port/status" | jq -c '{node,role,term,commit_index,last_applied,healthy_members}' || echo unreachable
done
```

**Resolution — in this order**

1. **Restore nodes, do not reconfigure.** Almost every quorum loss is 2 nodes down for a mundane reason. Bringing back *one* node restores quorum and the cluster heals itself with no data loss:
   ```bash
   docker compose start node-2
   # then watch for a leader
   watch -n1 'for p in 8081 8082 8083; do curl -s -m1 http://localhost:$p/status | jq -c "{node,role,term}"; done'
   ```
2. **If a node will not start**, fix that node (disk, OOM, corrupt log — see [Issue 4](#issue-4-node-down)). Recovering one existing member is always preferable to any reconfiguration.
3. **If a node's data is lost but the host is fine**, start it with an empty volume. It re-replicates from the survivor *once quorum exists* — so this only helps if at least one other member is healthy and you are restoring the second of three.
4. **Unrecoverable majority — accept data loss.** Only when 2 of 3 members are permanently gone and only one member's data survives. This is a **data-loss operation**: it declares the surviving node's log authoritative, discarding anything committed but not present on it. Get Platform Lead approval.
   ```bash
   # 4a. Snapshot the surviving node's state. This is your only copy.
   curl -s -XPOST http://localhost:8081/admin/snapshot > survivor.snap
   jq '{lastIncludedIndex, keys: (.state.records | length)}' survivor.snap

   # 4b. Stop everything and wipe the two lost members' volumes.
   docker compose down
   docker volume rm distributed-config_node2-data distributed-config_node3-data
   docker volume create distributed-config_node2-data
   docker volume create distributed-config_node3-data

   # 4c. Bring the cluster back. The survivor holds the only log, so it wins the
   #     election (the empty members cannot: their logs are not up to date).
   docker compose up -d
   node scripts/verify-data.ts
   ```
5. **Verify against the snapshot** you took, key by key, before declaring the incident over:
   ```bash
   jq -r '.state.records[] | "\(.key) \(.value)"' survivor.snap | while read -r k v; do
     got=$(curl -s "http://localhost:8080/config/$k" | jq -r '.value // "MISSING"')
     [ "$got" = "$v" ] || echo "MISMATCH $k: expected=$v got=$got"
   done
   echo "verification complete"
   ```

**Prevention**
- **5 members instead of 3** if you need to survive two failures (quorum 3, tolerates 2).
- Spread members across failure domains; never put two members on one host or one rack.
- Never restart two nodes at once. Roll one at a time and wait for `verify-data.ts` between steps.
- Run the backup procedure ([§7.3](#73-backup)) on a schedule so step 4 has a recent starting point.

---

### Issue 6: Elevated Error Rate

**Symptoms**
- `config:availability:ratio_rate5m` < 0.999
- Alerts: `ErrorRateHigh`, `LoadShedding`

**Start by reading the error codes** — this service returns a specific code for every failure mode, so the code tells you which runbook section applies:

```bash
curl -s http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum by (status) (rate(config_requests_total[5m]))' \
  | jq -r '.data.result[] | "\(.metric.status) \(.value[1])"'

# And the application-level reason, from the node logs:
docker compose logs --since 5m | grep -o '"code":"[A-Z_]*"' | sort | uniq -c | sort -rn
```

| Status / code | Meaning | Go to |
|---|---|---|
| `503 NO_LEADER` | No leader appeared within the parking window (~1.5 s), so the election is not converging | [Issue 1](#issue-1-leader-not-elected) |
| `503 NO_QUORUM` | Majority unreachable | [Issue 5](#issue-5-quorum-loss) |
| `503 DEGRADED` | The node that would execute the write is under memory pressure | [Issue 8](#issue-8-memory-pressure--degraded-mode) |
| `503 OVERLOADED` | Concurrency bulkhead full (> `maxConcurrentRequests`) | Below, step 2 |
| `503 LEADER_UNREACHABLE` | A follower could not forward to the leader | [Issue 1](#issue-1-leader-not-elected) / network |
| `504 TIMEOUT` | Entry did not commit within the request budget. **Outcome is unknown** — see [Issue 9](#issue-9-reported-lost-update--a-write-silently-superseded) before advising a retry | [Issue 2](#issue-2-replication-lag), [Issue 7](#issue-7-latency-regression) |
| `421 NOT_LEADER` | Client bypassed forwarding with a stale leader hint | Client bug — clients should follow the `leader` field |
| `400 INVALID_ARGUMENT` | Bad key or value | Client bug, not an incident |
| `404 NOT_FOUND` | Key absent | Usually a client bug; check for an unintended `DELETE` |
| `502` from nginx | No upstream answered | Check `docker compose ps` and nginx logs |

**Resolution**

1. **Correlate with a deploy.** `docker compose images`; roll back if the error rate started at the deploy.
2. **`OVERLOADED`** means the node shed load to protect itself. Confirm and then add capacity or raise the limit:
   ```bash
   curl -s http://localhost:8081/metrics | grep -E 'config_requests_inflight|config_requests_shed_total'
   MAX_CONCURRENT_REQUESTS=512 docker compose up -d --force-recreate node-1
   ```
   If a single client is responsible, rate-limit it at the load balancer first.
3. **Reads only**: point read traffic at stale reads to take the leader off the critical path — an explicit consistency trade-off, so get sign-off from the calling team:
   ```bash
   curl -s 'http://localhost:8080/config/<key>?consistency=stale'
   ```
4. **Writes only**: writes are single-leader by design. If write volume is the problem, the answer is a bigger leader or fewer writes, not more nodes.

**Verification:** `node scripts/load.ts --duration 60` exits 0 (all SLOs met).

---

### Issue 7: Latency Regression

**Symptoms**
- `WriteLatencyP99High` (> 100 ms) or `ReadLatencyP99High` (> 50 ms)

**Cost model — know where the time goes before you look anywhere else:**

| Operation | Cost |
|---|---|
| Write | 1 fsync (leader, overlapped) + 1 replication round trip to the nearest follower + 1 apply |
| Linearizable read | 1 ReadIndex heartbeat round trip to a quorum + local state lookup |
| Stale read | local map lookup, sub-millisecond |

So write latency ≈ `max(fsync, RTT)`, and read latency ≈ `RTT`. Two suspects only: **disk** and **network**.

**Diagnosis**

```bash
# Split the histogram: where is the time?
curl -s http://localhost:9090/api/v1/query --data-urlencode 'query=histogram_quantile(0.99, sum by (le) (rate(config_proposal_duration_seconds_bucket[5m])))' | jq -r '.data.result[0].value[1]'   # commit path
curl -s http://localhost:9090/api/v1/query --data-urlencode 'query=histogram_quantile(0.99, sum by (le) (rate(config_read_index_duration_seconds_bucket[5m])))' | jq -r '.data.result[0].value[1]'   # read-index path
curl -s http://localhost:9090/api/v1/query --data-urlencode 'query=histogram_quantile(0.99, sum by (le,peer) (rate(raft_rpc_duration_seconds_bucket[5m])))' | jq -r '.data.result[] | "\(.metric.peer) \(.value[1])"'  # per-peer RPC

# Disk: is fsync the bottleneck?
curl -s http://localhost:8081/status | jq '{last_log_index, persisted_index, delta: (.last_log_index - .persisted_index)}'

# Snapshot events cause a brief, expected tail spike.
curl -s http://localhost:8081/metrics | grep -E 'raft_snapshots_total|raft_log_size_bytes'

# Host contention.
docker stats --no-stream
```

**Resolution**

1. **Disk-bound** (`persisted_index` lagging, high proposal duration, low RPC duration): faster storage, or accept the durability trade-off with `RAFT_FSYNC=false` (documented risk: recent entries can be lost on an unclean shutdown).
2. **Network-bound** (high `raft_rpc_duration_seconds` for one peer): fix the path; check whether a breaker is flapping.
3. **Snapshot-induced tail.** Compaction rewrites the log file and briefly blocks appends. If snapshots are frequent, raise the threshold:
   ```bash
   SNAPSHOT_THRESHOLD_ENTRIES=10000 docker compose up -d --force-recreate node-1
   ```
4. **CPU starvation**: raise limits. `docker update --cpus=2 distributed-config-node-1`.
5. **A slow follower on the critical path.** Commit waits for the *fastest* follower, so one slow follower should not matter — if it does, the other follower is also unhealthy. Check both.

**Verification:** `node scripts/load.ts --duration 60` exits 0.

---

### Issue 8: Memory Pressure / Degraded Mode

**Symptoms**
- `node_degraded_mode` ≥ 1; `/status` shows `degradation.level` of `degraded` or `critical`
- That node returns `503 DEGRADED` for writes
- Alert: `NodeDegraded`; possibly a preceding `NodeDown` with `oom=true`

**Designed behaviour.** Past 80% heap the node protects its vote by shedding optional work rather than dying:

| Level | Heap | Behaviour |
|---|---|---|
| `normal` | < 80% | Everything served |
| `degraded` | ≥ 80% | Log compacted; **if leader, leadership is transferred away** (measured at 398 ms); writes this node would *execute* are shed with `503 DEGRADED` + `Retry-After`; writes it would merely forward are still forwarded; reads still served |
| `critical` | ≥ 92% | Also refuses list/scan requests (the only unbounded allocation in the read path) |

Two details make this safe rather than disruptive, and both were corrected after chaos experiment 5 measured the alternative:

- **Shedding happens after leader routing, not before.** A degraded *follower* still forwards writes, because forwarding is nearly free while executing a write costs a log entry, a durable append and a pending promise. Shedding before routing made 33% of cluster writes fail while a healthy leader was available.
- **A degraded leader hands off first.** Otherwise it would shed the writes that every other node forwards to it, and the whole cluster would be unwritable.

Losing writes on one node costs nothing. Losing the node costs a third of the cluster's fault tolerance.

**Diagnosis**

```bash
for port in 8081 8082 8083; do
  curl -s "http://localhost:$port/status" | jq -c '{node, role, degradation}'
done

curl -s http://localhost:8083/metrics | grep -E 'process_heap_used_bytes|process_resident_memory_bytes|node_degraded_mode|config_keys_total|raft_log_last_index'

docker stats --no-stream
docker inspect distributed-config-node-3 --format '{{.HostConfig.Memory}} {{.State.OOMKilled}}'
```

**Resolution**

1. **Find the growth source.** The two legitimate consumers are the key/value state (`config_keys_total`) and the uncompacted log (`raft_log_last_index - raft_snapshot_last_index`).
2. **Compact first — it is free and immediate:**
   ```bash
   curl -s -XPOST http://localhost:8083/admin/snapshot | jq '{lastIncludedIndex}'
   ```
3. **If the key count is the cause**, the data set has outgrown the node. Raise the heap and the container limit together:
   ```bash
   docker update --memory=1g --memory-swap=1g distributed-config-node-3
   NODE_OPTIONS=--max-old-space-size=768 docker compose up -d --force-recreate node-3
   ```
   Keep `--max-old-space-size` at roughly 60–70% of the container limit: the runtime needs headroom outside the V8 heap, and exceeding the cgroup limit means an OOM kill instead of a graceful degradation.
4. **If it is a leak** (heap grows with flat key count and flat log), restart the node — one at a time — and file a bug with a heap snapshot.
5. **After an OOM kill**, the restart policy brings the node back and it rebuilds state from its own log and snapshot. Verify: chaos experiment 5 measured this path end to end with no data loss.

**Prevention:** alert on `NodeDegraded` (it precedes the OOM kill); size the heap below the cgroup limit; keep `snapshotThresholdEntries` low enough that the log cannot dominate memory.

---

### Issue 9: Reported "Lost Update" — a Write Silently Superseded

> **Known limitation, not a bug you can fix at 03:00.** Read this so you can answer the question quickly and correctly when a team reports it.

**Symptoms**
- A team reports that a value they wrote successfully (`2xx`) later reverted to an older value
- All three replicas agree on the *older* value — this is not replica divergence
- Correlates with a period of elevated write latency or a recent failover

**What is happening.** The service has no request deduplication. When a write is slow, the load balancer retries it on another node. Both attempts commit. If the *first* attempt commits last, it overwrites the newer value, and every replica faithfully agrees on the stale one.

Measured in chaos experiments 3 and 4: 2 and 9 occurrences respectively, with an independent version audit confirming exactly 2 and 9 duplicate writes. See [chaos report Finding 1](chanuka-month6-chaos.md#finding-1).

**Diagnosis** — the store's `version` counts every applied write to a key, so it detects duplication directly:

```bash
# If version is much larger than the number of writes the client believes it
# made, writes are being duplicated.
curl -s "http://localhost:8080/config/<key>" | jq '{value, version, raft_index}'

# Find the duplicate entries in the log: the same value at two indices.
curl -s "http://localhost:8081/admin/log?limit=1000" \
  | jq '[.entries[] | select(.command.key=="<key>") | {index, term, value: .command.value}]'

# Was there a latency event? Duplicates only occur when a write is slow enough
# for the load balancer to retry it (proxy_read_timeout is 1s).
curl -s http://localhost:9090/api/v1/query \
  --data-urlencode 'query=histogram_quantile(0.99, sum by (le) (rate(config_request_duration_seconds_bucket{method="PUT"}[15m])))'
```

**Response**

1. **Confirm the value is now correct** and tell the reporting team to re-apply their intended value. Nothing is corrupt; one write was superseded.
2. **Do not** attempt to "repair" replicas — they are consistent with each other and with the log.
3. **Record it.** Track occurrences against the fix below; this is the service's top-priority known defect.

**Mitigation available today** (accept the trade-off deliberately, do not apply casually):

```bash
# Stop the LB retrying mutating methods. Removes the duplication, at the cost of
# client-visible errors during a failover that clients must then retry - which
# reintroduces the same problem unless they send a stable X-Request-Id AND the
# server deduplicates. Only useful as part of the real fix.
# nginx: add `proxy_next_upstream off;` in a `location ~ ^/config/` block
#        limited to PUT/DELETE.
```

**Permanent fix** (engineering work, not an on-call action): client sessions with request deduplication (Raft §6.3) — the state machine keeps `(clientId, requestId) → result` and returns the cached result for a replay. `X-Request-Id` is already carried into the log entry; only the session table is missing. A compare-and-swap API (`If-Match: <version>`) is a cheaper partial alternative.

**Prevention until then:** for keys where a lost update would be harmful, have callers read back and verify after writing, and prefer `If-Match`-style optimistic concurrency once available.

---

### Issue 10: Snapshot / Compaction Failure

**Symptoms**
- `raft_log_last_index - raft_snapshot_last_index` growing without bound
- `snapshot failed` in the logs
- Slow restarts (the whole log is replayed on boot)
- Alert: `LogGrowthUnbounded`

**Diagnosis**

```bash
for port in 8081 8082 8083; do
  curl -s "http://localhost:$port/status" | jq -c '{node, last_log_index, snapshot_index,
    uncompacted: (.last_log_index - .snapshot_index)}'
done
curl -s http://localhost:8081/metrics | grep -E 'raft_snapshots_total|raft_log_size_bytes'
docker logs distributed-config-node-1 --since 30m | grep -i snapshot
docker exec distributed-config-node-1 df -h /data
docker exec distributed-config-node-1 ls -la /data
```

**Resolution**

1. **Disk full** — the usual cause. A snapshot needs room for a temporary copy alongside the existing files. Free space, then compact manually.
2. **Trigger compaction by hand:**
   ```bash
   curl -s -XPOST http://localhost:8081/admin/snapshot | jq '{lastIncludedIndex, lastIncludedTerm}'
   ```
   `409`/`500` with "a snapshot is already in progress" means one is running; wait and re-check.
3. **Permissions** on `/data` (must be writable by uid `node`):
   ```bash
   docker exec distributed-config-node-1 sh -c 'touch /data/.probe && rm /data/.probe && echo writable'
   ```
4. **Left-over temp files** from a crashed snapshot are harmless — they are replaced atomically on the next attempt — but clean them if disk is tight:
   ```bash
   docker exec distributed-config-node-1 sh -c 'rm -f /data/*.tmp'
   ```

**Prevention:** alert on `/data` usage at 70%; keep the log compacted; remember restart time grows linearly with uncompacted log length.

---

## 7. Operational Procedures

### 7.1 Scaling up (adding a member)

> **Read this first.** This build has a **static membership list** (`CLUSTER_PEERS`); it does not implement Raft joint consensus. Adding a member therefore requires a rolling restart of every node, and quorum changes as a result. Going from 3 to 5 members raises quorum from 2 to 3 — the cluster becomes *less* available to single failures during the transition, so do this in a maintenance window.

1. **Pre-flight.** Cluster fully healthy — do not start with a degraded cluster:
   ```bash
   node scripts/verify-data.ts   # must be 10/10
   ```
2. **Back up** ([§7.3](#73-backup)). This is a membership change; have a restore point.
3. **Prepare the new members' config.** Add `node-4` and `node-5` to `CLUSTER_PEERS` in `docker-compose.yml` for *all* services. Add 5 members, not 4 — even member counts add cost without adding fault tolerance (quorum of 4 is 3, the same as for 5).
4. **Start the new members first,** so they can be voted for as soon as the others learn about them:
   ```bash
   docker compose up -d node-4 node-5
   ```
5. **Roll the existing members one at a time, followers before the leader.** Each restart is a graceful `SIGTERM`, so the leader hands off rather than being elected around:
   ```bash
   LEADER=$(curl -s http://localhost:8080/status | jq -r .leader)
   for n in node-1 node-2 node-3; do
     [ "$n" = "$LEADER" ] && continue
     docker compose up -d --force-recreate "$n"
     sleep 5 && node scripts/verify-data.ts || { echo "STOP: cluster unhealthy"; break; }
   done
   docker compose up -d --force-recreate "$LEADER"     # last
   ```
6. **Wait for the new members to catch up:**
   ```bash
   watch -n1 'curl -s http://localhost:8080/admin/replication-status | jq ".followers"'
   ```
7. **Update the load balancer** — add the new nodes to `nginx/nginx.conf` and reload:
   ```bash
   docker compose up -d --force-recreate lb
   ```
8. **Verify:** `node scripts/verify-data.ts`, `quorum_size` now 3, `node scripts/load.ts --duration 60`.

### 7.2 Scaling down (removing a member)

1. **Check the arithmetic first.** After removal, `remaining ≥ 2` and quorum must still be reachable. Never remove a member from a cluster that is already degraded.
2. **Never remove the leader.** Hand off first:
   ```bash
   curl -s -XPOST http://localhost:8081/admin/stepdown | jq
   ```
3. **Remove it from the load balancer** so clients stop arriving, then stop it:
   ```bash
   docker compose stop node-3
   ```
4. **Update `CLUSTER_PEERS`** everywhere and roll the remaining members one at a time (as in §7.1 step 5). Until you do, the survivors still count the removed node in their quorum arithmetic.
5. **Verify** and remove the volume once you are confident: `docker volume rm distributed-config_node3-data`.

### 7.3 Backup

A snapshot is a complete, self-describing copy of the committed state — safe to take from any node, but prefer the leader for the freshest data.

```bash
#!/usr/bin/env bash
# backup.sh — run from the repository root
set -euo pipefail

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUT="backups/config-${STAMP}.snap"
mkdir -p backups

LEADER_PORT=$(for p in 8081 8082 8083; do
  role=$(curl -s -m 2 "http://localhost:$p/status" | jq -r '.role // "unknown"')
  [ "$role" = "leader" ] && echo "$p" && break
done)
[ -n "${LEADER_PORT:-}" ] || { echo "no leader; refusing to back up"; exit 1; }

curl -sf -XPOST "http://localhost:${LEADER_PORT}/admin/snapshot" -o "$OUT"

# Verify before trusting it.
jq -e '.lastIncludedIndex > 0 and (.state.records | type == "array")' "$OUT" >/dev/null \
  || { echo "backup failed verification"; exit 1; }
echo "$OUT  index=$(jq -r .lastIncludedIndex "$OUT")  keys=$(jq -r '.state.records | length' "$OUT")"
```

Schedule hourly, retain 7 days locally plus 30 days off-host. **A backup you have not restored is not a backup** — exercise §7.4 quarterly against a scratch cluster.

### 7.4 Restore

> **Destructive.** Restoring overwrites committed state and discards anything newer than the snapshot. Requires Platform Lead approval outside a drill.

```bash
SNAP=backups/config-20260729T190000Z.snap

# 1. Sanity-check the snapshot BEFORE touching the cluster.
jq -e '.lastIncludedIndex and .lastIncludedTerm and .state' "$SNAP" >/dev/null && echo "snapshot readable"
jq -r '{index: .lastIncludedIndex, keys: (.state.records | length)}' "$SNAP"

# 2. Stop clients, keep the cluster up.
docker compose stop lb

# 3. Wipe state on every member so none of them can win an election with newer
#    data than the snapshot you are restoring.
docker compose stop node-1 node-2 node-3
for v in node1-data node2-data node3-data; do
  docker run --rm -v "distributed-config_${v}:/data" alpine sh -c 'rm -f /data/*'
done

# 4. Start a single member and load the snapshot into it. /admin/restore is
#    rejected on a leader, so do this while it is still a follower.
docker compose start node-1
until curl -sf -m 1 http://localhost:8081/health >/dev/null; do sleep 0.5; done
curl -sf -XPOST http://localhost:8081/admin/restore \
  -H 'content-type: application/json' --data-binary "@${SNAP}" | jq

# 5. Bring up the rest; they replicate the restored state from node-1.
docker compose start node-2 node-3
docker compose start lb

# 6. Verify.
node scripts/verify-data.ts
jq -r '.state.records[] | "\(.key) \(.value)"' "$SNAP" | while read -r k v; do
  got=$(curl -s "http://localhost:8080/config/$k" | jq -r '.value // "MISSING"')
  [ "$got" = "$v" ] || echo "MISMATCH $k expected=$v got=$got"
done
echo "restore verification complete"
```

### 7.5 Rolling deploy

```bash
# Followers first, leader last. Each stop is a graceful SIGTERM, so the leader
# transfers leadership (~1 round trip) instead of being timed out (~1.6 s).
LEADER=$(curl -s http://localhost:8080/status | jq -r .leader)
docker compose build

for n in node-1 node-2 node-3; do
  [ "$n" = "$LEADER" ] && continue
  docker compose up -d --no-deps "$n"
  sleep 5
  node scripts/verify-data.ts || { echo "ABORT: cluster unhealthy after $n"; exit 1; }
done

docker compose up -d --no-deps "$LEADER"
sleep 5 && node scripts/verify-data.ts && node scripts/load.ts --duration 30
```

**Never** `docker compose up -d` all three at once: that removes quorum and takes a write outage.

### 7.6 Planned failover / node maintenance

```bash
# Hand leadership to a specific node, or let the leader pick the most caught-up follower.
curl -s -XPOST http://localhost:8081/admin/stepdown \
  -H 'content-type: application/json' -d '{"target":"node-2"}' | jq
curl -s http://localhost:8080/status | jq '{leader, term}'
```

Then drain and maintain the now-follower node. See [chanuka-month6-failover.md](chanuka-month6-failover.md) §Scenario 1 for measured impact.

---

## 8. Post-Incident

### 8.1 Recovery verification checklist

Do not close an incident until **all** of these pass:

- [ ] `node scripts/verify-data.ts` reports 10/10 checks passed
- [ ] `docker compose ps` shows all members `Up (healthy)`
- [ ] Exactly one leader; all nodes agree on leader and term
- [ ] Identical `state.digest` and `last_applied` on every node
- [ ] Replication lag < 10 entries for every follower
- [ ] All circuit breakers `closed`
- [ ] No node in `degradation.level != "normal"`
- [ ] `node scripts/load.ts --duration 60` exits 0 (all SLOs met)
- [ ] Error rate back to baseline for 15 minutes
- [ ] `raft_leader_changes_total` flat for 15 minutes
- [ ] A fresh backup taken and verified ([§7.3](#73-backup))
- [ ] Error budget consumption recorded
- [ ] Alerts resolved in PagerDuty; no silences left in place

### 8.2 Post-mortem template

```markdown
# Post-mortem: <short title>

- **Date / duration:** <UTC start> — <UTC end> (<N> minutes)
- **Severity:** P1 / P2 / P3
- **Author / reviewers:** <name> / <names>
- **Status:** draft | in review | published

## Impact
- Client-visible: <e.g. writes returned 503 for 4m12s; reads unaffected>
- Requests affected: <count and %>
- Error budget consumed: <minutes> of 43.2 (<%> of the 30-day budget)
- Data loss: <none | describe precisely, with the keys and indices involved>

## Timeline (UTC)
| Time | Event | Source |
|---|---|---|
| 14:02:11 | `node-1` OOM-killed | `docker inspect` |
| 14:02:12 | `node-3` starts election, term 8 → 9 | node-3 logs |
| 14:02:13 | `node-3` becomes leader; writes recover | node-3 logs, LB metrics |
| ... | ... | ... |

## Root cause
<The mechanism, not the trigger. "node-1 was OOM-killed" is a trigger;
"the uncompacted log grew unbounded because snapshots were failing on a full
disk, and nothing alerted on it" is a root cause.>

## Detection
- How we found out: <alert name | customer report | someone noticed>
- Time to detect: <duration>. Was there an earlier signal we missed?

## Response
- What we tried, in order, and what each attempt told us
- What worked, and why
- Anything that made it worse

## What went well
-

## What went badly
-

## Where we got lucky
<e.g. "the second node did not fail during the 6 minutes we ran on 2 of 3">

## Action items
| # | Action | Type | Owner | Due | Ticket |
|---|---|---|---|---|---|
| 1 | Alert on `/data` usage > 70% | prevent | | | |
| 2 | Add snapshot-failure alert | detect | | | |
| 3 | Add the failure to the chaos suite | verify | | | |

## Lessons learned
-
```

### 8.3 Feeding incidents back into the chaos suite

Every P1 should end with a new experiment in `scripts/chaos.ts`, so the same failure cannot recur unnoticed:

```bash
node scripts/chaos.ts            # full suite, ~10 minutes
node scripts/chaos.ts 1 3        # a subset
# Results land in results/chaos-results.json and results/chaos-summary.md
```

---

## 9. Command Appendix

```bash
# --- state -----------------------------------------------------------------
curl -s http://localhost:8080/status | jq                       # via the load balancer
curl -s http://localhost:8081/status | jq                       # a specific node
curl -s http://localhost:8081/admin/replication-status | jq     # per-follower progress
curl -s "http://localhost:8081/admin/log?limit=20" | jq         # raw Raft log tail
curl -s http://localhost:8081/metrics                           # Prometheus exposition
curl -s http://localhost:8081/health                            # liveness (never depends on quorum)
curl -s http://localhost:8081/ready                             # readiness (503 during an election)

# --- data ------------------------------------------------------------------
curl -s -XPUT http://localhost:8080/config/feature/flag \
  -H 'content-type: application/json' -d '{"value":"on"}' | jq
curl -s http://localhost:8080/config/feature/flag | jq                        # linearizable
curl -s 'http://localhost:8083/config/feature/flag?consistency=stale' | jq    # local, may be behind
curl -s 'http://localhost:8080/config?prefix=feature/' | jq
curl -s -XDELETE http://localhost:8080/config/feature/flag | jq

# --- control ---------------------------------------------------------------
curl -s -XPOST http://localhost:8081/admin/stepdown -d '{"target":"node-2"}' | jq
curl -s -XPOST http://localhost:8082/election/trigger | jq
curl -s -XPOST http://localhost:8083/admin/become-follower | jq
curl -s -XPOST http://localhost:8083/admin/resync | jq
curl -s -XPOST http://localhost:8081/admin/snapshot > backup.snap

# --- fault injection (dev/staging only; CHAOS_ENABLED must be true) --------
curl -s -XPOST http://localhost:8081/chaos/partition -d '{"peers":["node-2","node-3"],"direction":"both"}' | jq
curl -s -XPOST http://localhost:8081/chaos/latency   -d '{"ms":300}' | jq
curl -s -XPOST http://localhost:8081/chaos/drop      -d '{"rate":0.3}' | jq
curl -s -XPOST http://localhost:8081/chaos/reset | jq
curl -s http://localhost:8081/chaos/state | jq

# --- containers ------------------------------------------------------------
docker compose ps
docker compose logs -f --tail 100 node-1
docker compose logs --since 10m | grep -E 'became leader|lost contact with quorum|degraded'
docker compose restart node-3
docker stats --no-stream
docker inspect distributed-config-node-1 --format '{{.State.Status}} oom={{.State.OOMKilled}} restarts={{.RestartCount}}'

# --- verification ----------------------------------------------------------
node scripts/verify-data.ts                       # 10 consistency checks, exit code is the gate
node scripts/load.ts --duration 60                # SLO smoke test
node scripts/chaos.ts                             # full chaos suite
npm test                                          # 142 unit + integration tests
```

### Production hardening checklist

This prototype is deliberately open for experimentation. Before running it anywhere real:

- [ ] `CHAOS_ENABLED=false` — the `/chaos/*` endpoints can partition a live cluster
- [ ] Authentication and authorisation on `/admin/*` and `/config/*` (there is none today)
- [ ] TLS on both the client port and the Raft port; the Raft port must never be internet-reachable
- [ ] `LOG_LEVEL=info` (not `debug` — it logs every AppendEntries)
- [ ] Members spread across failure domains, with anti-affinity
- [ ] `/data` on durable, monitored storage with `RAFT_FSYNC=true`
- [ ] Backups scheduled, off-host, and restore-tested
- [ ] Grafana and Prometheus not exposed with default credentials
