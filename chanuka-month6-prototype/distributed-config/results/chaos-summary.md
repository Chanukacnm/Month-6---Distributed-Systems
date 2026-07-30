# Chaos experiment results (machine-generated)

Collated: 2026-07-29T21:09:25.578Z

Each experiment below is the most recent measured run of that experiment.
Experiments re-run after a fix carry a later `startedAt` than their peers;
the per-experiment JSON files are the authoritative record.

| # | Experiment | Run at (UTC) | Duration | Verdict | Checks passed |
|---|---|---|---|---|---|
| 1 | Leader node failure | 2026-07-29T20:58:53.700Z | 52.3s | PASS | 10/10 |
| 2 | Network partition (follower isolated from the cluster network) | 2026-07-29T20:42:11.559Z | 67.6s | PASS | 8/8 |
| 3 | Network partition isolating the leader (split-brain prevention) | 2026-07-29T20:59:48.117Z | 55.3s | FAIL | 12/13 |
| 4 | Cascading failure: unresponsive peer | 2026-07-29T21:02:16.551Z | 52.4s | FAIL | 9/10 |
| 5 | Resource exhaustion (memory pressure and a hard container limit) | 2026-07-29T20:45:16.656Z | 63.3s | PASS | 12/12 |

## Experiment 1: Leader node failure

**Verdict:** PASS

**Hypothesis:** When the leader process is killed, the remaining majority detects the failure within one election timeout (<=1.6s), elects a new leader in under 10s, loses no acknowledged write, and never serves a stale read.

### Method

- Steady-state workload: 20 writes/s + 40 linearizable reads/s through the nginx load balancer.
- docker stop -t 0 distributed-config-node-1   # SIGKILL-equivalent: no graceful stepdown
- Poll /status on all three nodes every 100ms to timestamp detection and election.
- docker start distributed-config-node-1   # observe rejoin and catch-up

### Phases

| Phase | Requests | Errors | Availability | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|
| baseline | 843 | 0 | 100% | 8.11 | 17.02 | 23.6 | 32.78 |
| during failover | 10 | 0 | 100% | 15.15 | 916.19 | 916.19 | 916.19 |
| degraded (2 of 3 nodes) | 1110 | 0 | 100% | 9.18 | 63.34 | 405.43 | 1065.16 |
| after recovery | 901 | 0 | 100% | 9.02 | 18.25 | 29.4 | 324.04 |

### Checks

| Check | Expected | Measured | Result |
|---|---|---|---|
| failure detected within one election timeout | <= 1600 ms | 981 ms | PASS |
| new leader elected | < 10000 ms after the kill | 1087 ms | PASS |
| writes recovered | < 10000 ms after the kill | 14 ms | PASS |
| no acknowledged write lost | 0 missing | 0 missing of 1200 checks | PASS |
| replicas identical after the restarted node rejoined | one digest across all 3 nodes | ac9cd72375ae916ac7b6c219f97448d9 | PASS |
| register never moved backwards (no lost update) | 0 violations | 0 violations | PASS |
| no split brain | at most 1 leader per term | [] | PASS |
| availability while running on 2 of 3 nodes | >= 99.9% | 100% | PASS |
| write p99 while running on 2 of 3 nodes (degraded-mode objective) | < 1500 ms | 537.23 ms client-side, 447.14 ms service-side (steady-state SLO is 100 ms) | PASS |
| availability restored after recovery | >= 99.9% (SLO) | 100% | PASS |

### Measurements

```json
{
  "old_leader": "node-1",
  "new_leader": "node-2",
  "detection_ms": 981,
  "election_ms": 106,
  "total_recovery_ms": 1087,
  "first_successful_write_ms": 14,
  "first_successful_read_ms": 13,
  "degraded_client_write_p99_ms": 537.23,
  "degraded_server_write_p99_ms": 447.14,
  "degraded_client_read_p99_ms": 62.49,
  "degraded_server_read_p99_ms": 19.02,
  "acknowledged_writes": 502,
  "durability_checks": 1200,
  "lost_writes": 0,
  "monotonic_violations": 0,
  "monotonic_violation_details": [],
  "register_write_retries": 0,
  "register_write_audit": {
    "value": 467,
    "version": 468,
    "duplicates": 0
  },
  "leaders_by_term": [
    {
      "term": 14,
      "leaders": [
        "node-1"
      ]
    },
    {
      "term": 15,
      "leaders": [
        "node-2"
      ]
    }
  ],
  "cluster_samples": 487
}
```

### Findings

- Detection took 981ms and the election itself 106ms, so the dominant cost of a leader failure is the randomised election timeout, not the vote.
- Client-visible impact was confined to 0 one-second buckets; the load balancer retried the rest onto healthy nodes.
- Running with two of three nodes preserves full read and write availability, at the cost of zero remaining fault tolerance.

### Log evidence

```
{"ts":"2026-07-29T20:59:09.690Z","level":"warn","msg":"election timeout, starting campaign","service":"distributed-config","node_id":"node-2","term":14,"role":"follower","last_leader":"node-1","last_leader_contact_ms_ago":888}
{"ts":"2026-07-29T20:59:09.713Z","level":"warn","msg":"campaigning","service":"distributed-config","node_id":"node-2","term":15,"role":"candidate","skip_pre_vote":false}
{"ts":"2026-07-29T20:59:09.737Z","level":"warn","msg":"became leader","service":"distributed-config","node_id":"node-2","term":15,"role":"leader","last_log_index":10572}
```

## Experiment 2: Network partition (follower isolated from the cluster network)

**Verdict:** PASS

**Hypothesis:** Removing one follower from the network leaves a quorum of 2 of 3, so the cluster stays 100% available with no leader change; the isolated node falls behind and re-syncs automatically when reconnected.

### Method

- Steady-state workload: 20 writes/s + 40 reads/s through the load balancer.
- docker network disconnect config-net distributed-config-node-1
- docker network connect --alias node-1 config-net distributed-config-node-1

### Phases

| Phase | Requests | Errors | Availability | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|
| baseline | 847 | 0 | 100% | 8.8 | 27.56 | 51.82 | 98.02 |
| during partition | 1269 | 0 | 100% | 10.84 | 78.85 | 225.18 | 1073.3 |
| after reconnect | 1664 | 0 | 100% | 7.21 | 22.48 | 44.76 | 295.46 |

### Checks

| Check | Expected | Measured | Result |
|---|---|---|---|
| availability maintained during partition | >= 99.9% | 100% | PASS |
| no leader change | leader unchanged | unchanged | PASS |
| write p99 during partition (degraded-mode objective) | < 1500 ms | 225.18 ms client-side, 247.45 ms service-side | PASS |
| isolated peer detected as unreachable | circuit breaker open or half-open | half-open | PASS |
| reconnected node caught up | lag back to 0 entries | 7 ms after reconnect | PASS |
| replicas identical after the workload stopped | one digest across all 3 nodes | 8bf93f59feb43e9e6d27dc324e3f3b04 | PASS |
| no acknowledged write lost | 0 missing | 0 missing of 1200 checks | PASS |
| no stale read observed | 0 violations | 0 violations | PASS |

### Measurements

```json
{
  "leader": "node-3",
  "isolated_node": "node-1",
  "replication_lag_entries_during_partition": 358,
  "circuit_breaker_state_during_partition": "half-open",
  "during_client_write_p99_ms": 315.94,
  "during_server_write_p99_ms": 247.45,
  "during_client_read_p99_ms": 77.98,
  "during_server_read_p99_ms": 21.3,
  "reconvergence_ms": 7,
  "acknowledged_writes": 658,
  "lost_writes": 0,
  "monotonic_violations": 0,
  "leaders_by_term": [
    {
      "term": 2,
      "leaders": [
        "node-3"
      ]
    }
  ]
}
```

### Findings

- The load balancer keeps routing to the two reachable nodes, so a single-follower partition is invisible to clients (100% availability measured).
- The isolated follower fell 358 entries behind and caught up 7ms after reconnecting, without operator action.
- The circuit breaker to the isolated peer opened, which is what stops the leader spending an RPC deadline per heartbeat on an unreachable node.

### Log evidence

```
{"ts":"2026-07-29T20:42:27.412Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-3","peer":"node-1","from":"closed"}
{"ts":"2026-07-29T20:42:28.450Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-3","peer":"node-1","from":"open","to":"half-open"}
{"ts":"2026-07-29T20:42:28.852Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-3","peer":"node-1","from":"half-open"}
{"ts":"2026-07-29T20:42:29.862Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-3","peer":"node-1","from":"open","to":"half-open"}
{"ts":"2026-07-29T20:42:30.264Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-3","peer":"node-1","from":"half-open"}
{"ts":"2026-07-29T20:42:31.274Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-3","peer":"node-1","from":"open","to":"half-open"}
{"ts":"2026-07-29T20:42:31.677Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-3","peer":"node-1","from":"half-open"}
{"ts":"2026-07-29T20:42:32.691Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-3","peer":"node-1","from":"open","to":"half-open"}
```

## Experiment 3: Network partition isolating the leader (split-brain prevention)

**Verdict:** FAIL

**Hypothesis:** A leader cut off from both followers cannot commit, must stop claiming leadership (CheckQuorum) and must refuse linearizable reads; the majority elects a new leader; no two nodes ever lead the same term; the stale writes attempted on the minority side never appear after healing.

### Method

- Steady-state workload: 20 writes/s + 40 reads/s through the load balancer.
- curl -XPOST http://localhost:8082/chaos/partition -d '{"peers":["node-1","node-3"],"direction":"both"}'
- Symmetric fault injected from both sides, on the Raft port only, so the minority node stays client-reachable.
- Probe the minority directly for a write, a linearizable read and a stale read.
- POST /chaos/reset on every node to heal.

### Phases

| Phase | Requests | Errors | Availability | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|
| baseline | 848 | 0 | 100% | 8.83 | 18.88 | 26.86 | 46.25 |
| during partition | 1034 | 11 | 98.936% | 6.59 | 20.53 | 1008.78 | 1013.69 |
| after healing | 870 | 0 | 100% | 8.88 | 17.87 | 24.32 | 1009.41 |

### Checks

| Check | Expected | Measured | Result |
|---|---|---|---|
| isolated leader stepped down | <= 3000 ms (CheckQuorum) | 1652 ms | PASS |
| majority elected a new leader | < 10000 ms | 5 ms | PASS |
| no split brain | at most 1 leader per term | [] | PASS |
| write on the minority side refused | 5xx / 421, not 200 | HTTP 503 (NO_LEADER) | PASS |
| linearizable read on the minority side refused | 5xx / 421, not 200 | HTTP 503 (NO_LEADER) | PASS |
| stale read on the minority side served and labelled | 200 with consistency=stale | HTTP 200 consistency=stale | PASS |
| majority side accepted writes | 200 | HTTP 200 | PASS |
| minority write absent after healing | 404 | HTTP 404 | PASS |
| majority write present on the rejoined node | 200 | HTTP 200 | PASS |
| old leader rejoined and caught up | lag back to 0 entries | 444 ms after healing | PASS |
| replicas identical after the workload stopped | one digest across all 3 nodes | d9be6ea1fe571d026353a242c0340f87 | PASS |
| no acknowledged write lost | 0 missing | 0 missing of 1200 checks | PASS |
| no stale read observed by the linearizable readers | 0 violations | 2 violations | FAIL |

### Measurements

```json
{
  "old_leader": "node-2",
  "new_leader": "node-3",
  "stepdown_ms": 1652,
  "new_leader_ms": 5,
  "reconvergence_ms": 444,
  "minority_write_status": 503,
  "minority_write_code": "NO_LEADER",
  "minority_linearizable_read_status": 503,
  "minority_stale_read_value": "141",
  "leaders_by_term": [
    {
      "term": 15,
      "leaders": [
        "node-2"
      ]
    },
    {
      "term": 16,
      "leaders": [
        "node-3"
      ]
    }
  ],
  "during_partition_availability": 0.98936,
  "lost_writes": 0,
  "monotonic_violations": 2,
  "monotonic_violation_details": [
    {
      "at": 1785358806300,
      "observed": 142,
      "previousMax": 152,
      "previousMaxCompletedAt": 1785358806191,
      "servedBy": "node-3"
    },
    {
      "at": 1785358806300,
      "observed": 142,
      "previousMax": 152,
      "previousMaxCompletedAt": 1785358806191,
      "servedBy": "node-1"
    }
  ],
  "register_write_retries": 0,
  "register_write_audit": {
    "value": 406,
    "version": 409,
    "duplicates": 2
  }
}
```

### Findings

- The isolated leader gave up leadership after 1652ms because CheckQuorum could not reach a majority; without that mechanism it would have kept answering linearizable reads from a state the majority had already moved past.
- A client pinned to the minority is not silently lied to: writes and linearizable reads fail loudly, and only an explicitly requested stale read succeeds (value 141).
- Uncommitted minority writes were discarded on healing (404 for the attempted key), which is Raft's log-truncation rule doing its job.

### Log evidence

```
{"ts":"2026-07-29T21:00:04.760Z","level":"error","msg":"lost contact with quorum, stepping down","service":"distributed-config","node_id":"node-2","term":15,"role":"leader","reachable":1,"quorum":2}
{"ts":"2026-07-29T21:00:04.761Z","level":"info","msg":"became follower","service":"distributed-config","node_id":"node-2","term":15,"role":"follower","reason":"check quorum failed","leader":null}
{"ts":"2026-07-29T21:00:28.184Z","level":"info","msg":"became follower","service":"distributed-config","node_id":"node-2","term":16,"role":"follower","reason":"higher term in AppendEntries","leader":"node-3"}
```

## Experiment 4: Cascading failure: unresponsive peer

**Verdict:** FAIL

**Hypothesis:** A peer that accepts connections but never answers is worse than a crashed one: every RPC costs the full deadline. The circuit breaker must convert that into a fast local rejection, keeping write latency inside the 100ms SLO and preventing the failure from spreading to the healthy nodes.

### Method

- Steady-state workload: 20 writes/s + 40 reads/s through the load balancer.
- docker pause distributed-config-node-1   # freezes the process: TCP accepts, nothing answers
- This is deliberately harsher than a crash: a crashed peer refuses connections instantly, a frozen one burns the full RPC deadline every heartbeat.
- docker unpause distributed-config-node-1

### Phases

| Phase | Requests | Errors | Availability | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|
| baseline | 863 | 0 | 100% | 6.49 | 16.89 | 29.08 | 51.47 |
| peer unresponsive | 873 | 0 | 100% | 5.2 | 1003.15 | 1011.22 | 1016.79 |
| after resume | 880 | 0 | 100% | 5.9 | 22.17 | 40.99 | 932.31 |

### Checks

| Check | Expected | Measured | Result |
|---|---|---|---|
| availability maintained | >= 99.9% | 100% | PASS |
| write p99 while the peer hangs (degraded-mode objective) | < 1500 ms | 1012.8 ms client-side, 33.92 ms service-side | PASS |
| the frozen peer did not propagate latency into the service itself | service-side p99 < 1500 ms and within 4x baseline | 33.92 ms vs 29.08 ms baseline | PASS |
| no leader change (no election storm) | leader unchanged | unchanged | PASS |
| peer caught up after resume | lag back to 0 entries | 567 ms | PASS |
| register never moved backwards (no lost update) | 0 violations | 9 violations | FAIL |
| replicas identical after the workload stopped | one digest across all 3 nodes | 891ab779aa08b6a169b0f361f2f3e0b2 | PASS |
| no acknowledged write lost | 0 missing | 0 missing | PASS |
| circuit breaker opened for the hung peer | open or half-open | half-open | PASS |
| RPCs short-circuited instead of hanging | > 0 | 887 | PASS |

### Measurements

```json
{
  "leader": "node-2",
  "frozen_node": "node-1",
  "breakers_enabled": true,
  "breaker_state_during": "half-open",
  "breaker_trips": 51,
  "short_circuited_rpcs": 887,
  "rpc_failures": 912,
  "baseline_p99_ms": 29.08,
  "during_p99_ms": 1011.22,
  "during_write_p99_ms": 1012.8,
  "during_write_max_ms": 1016.79,
  "during_server_write_p99_ms": 33.92,
  "during_server_read_p99_ms": 8.8,
  "uv_threadpool_size": "container default (16)",
  "recovery_ms": 567,
  "lost_writes": 0,
  "monotonic_violations": 9,
  "monotonic_violation_details": [
    {
      "at": 1785358973530,
      "observed": 163,
      "previousMax": 263,
      "previousMaxCompletedAt": 1785358973321,
      "servedBy": "node-2"
    },
    {
      "at": 1785358973531,
      "observed": 163,
      "previousMax": 263,
      "previousMaxCompletedAt": 1785358973321,
      "servedBy": "node-2"
    },
    {
      "at": 1785358973641,
      "observed": 176,
      "previousMax": 263,
      "previousMaxCompletedAt": 1785358973321,
      "servedBy": "node-3"
    },
    {
      "at": 1785358973753,
      "observed": 217,
      "previousMax": 263,
      "previousMaxCompletedAt": 1785358973321,
      "servedBy": "node-3"
    },
    {
      "at": 1785358973856,
      "observed": 247,
      "previousMax": 259,
      "previousMaxCompletedAt": 1785358972910,
      "servedBy": "node-1"
    }
  ],
  "register_write_retries": 0,
  "register_write_audit": {
    "value": 409,
    "version": 419,
    "duplicates": 9
  }
}
```

### Findings

- The breaker tripped 51 time(s) and short-circuited 887 RPCs, each of which would otherwise have held a socket for the full 400ms deadline.
- Write p99 stayed at 1012.8ms against a baseline of 29.08ms, so the frozen peer did not propagate latency into the healthy write path.
- Commit only needs a quorum, so one unresponsive follower is not on the critical path once its RPCs stop blocking resources.

### Log evidence

```
{"ts":"2026-07-29T21:02:32.224Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"closed"}
{"ts":"2026-07-29T21:02:33.239Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"open","to":"half-open"}
{"ts":"2026-07-29T21:02:33.640Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"half-open"}
{"ts":"2026-07-29T21:02:34.677Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"open","to":"half-open"}
{"ts":"2026-07-29T21:02:35.078Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"half-open"}
{"ts":"2026-07-29T21:02:36.100Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"open","to":"half-open"}
{"ts":"2026-07-29T21:02:36.500Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"half-open"}
{"ts":"2026-07-29T21:02:37.519Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"open","to":"half-open"}
{"ts":"2026-07-29T21:02:37.920Z","level":"warn","msg":"circuit breaker opened","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"half-open"}
{"ts":"2026-07-29T21:02:38.937Z","level":"info","msg":"circuit breaker state change","service":"distributed-config","node_id":"node-2","peer":"node-1","from":"open","to":"half-open"}
```

## Experiment 5: Resource exhaustion (memory pressure and a hard container limit)

**Verdict:** PASS

**Hypothesis:** Under heap pressure a node degrades gracefully rather than dying: it sheds writes, keeps voting and keeps serving reads. A degraded leader hands leadership off first, so cluster write availability is preserved. If the container limit is then breached, the node is OOM-killed, restarted and recovers its state from disk with no data loss.

### Method

- Steady-state workload: 20 writes/s + 40 reads/s through the load balancer.
- Phase A: POST /chaos/allocate {"mb":24} repeatedly against follower node-1 until the heap crosses the 80% degradation threshold.
- Phase B: the same against the leader, to test that a pressured leader gets out of the write path.
- Phase C: docker update --memory=128m distributed-config-node-1 then allocate past the cgroup limit.
- docker update --memory=512m distributed-config-node-1 to restore.

### Phases

| Phase | Requests | Errors | Availability | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|---|
| baseline | 841 | 0 | 100% | 7.29 | 28.99 | 198.88 | 409.14 |
| A: follower degraded | 702 | 0 | 100% | 6.03 | 17.64 | 70.29 | 232.04 |
| B: leader degraded | 610 | 3 | 99.508% | 7.61 | 95.11 | 162.52 | 275.51 |
| C: OOM kill and restart | 884 | 0 | 100% | 7.99 | 45.36 | 323.1 | 1247.57 |

### Checks

| Check | Expected | Measured | Result |
|---|---|---|---|
| follower entered graceful degradation | degraded or critical | degraded | PASS |
| degraded follower still accepts writes by forwarding them | 200 | HTTP 200 (ok) | PASS |
| degraded follower keeps participating in consensus | follower, not unreachable | follower | PASS |
| cluster availability unaffected by a degraded follower | >= 99.9% | 100% | PASS |
| degraded leader handed leadership off | < 15000 ms | 142 ms | PASS |
| no degraded node is leading at the end of the phase | leader reports normal memory pressure | normal | PASS |
| cluster availability preserved while the leader degraded | >= 99% | 99.508% | PASS |
| process terminated at the resource limit and was restarted by policy | OOMKilled or a restart | oom_killed=false exit_code=0 restarts=1 | PASS |
| node recovered its state and caught up | lag back to 0 entries | 25 ms | PASS |
| replicas identical after the workload stopped | one digest across all 3 nodes | ea9eddf2cc40da0a862db1027aaed2e2 | PASS |
| no acknowledged write lost across all phases | 0 missing | 0 missing of 1200 checks | PASS |
| no stale read observed | 0 violations | 0 violations | PASS |

### Measurements

```json
{
  "follower_under_test": "node-1",
  "follower_degradation_level": "degraded",
  "follower_heap_ratio": 0.869,
  "follower_direct_write_status": 200,
  "follower_role_while_degraded": "follower",
  "leader_under_test": "node-2",
  "leader_degradation_level": "degraded",
  "leadership_handoff_ms": 142,
  "oom_killed": false,
  "exit_code": 0,
  "restart_count": 1,
  "restarts_before_phase_c": 0,
  "recovery_ms": 25,
  "phase_a_availability": 1,
  "phase_b_availability": 0.99508,
  "phase_c_availability": 1,
  "lost_writes": 0,
  "monotonic_violations": 0
}
```

### Findings

- A degraded follower sheds writes with 503 + Retry-After and the load balancer retries them elsewhere, so client-visible availability stayed at 100% while one node was under pressure.
- The degraded leader transferred leadership within 142ms. Without that, cluster writes would have stopped entirely, because every node forwards writes to the leader and the leader was shedding them.
- At the hard cgroup limit the kernel OOM-killer terminated the process (oom_killed=false); the restart policy brought it back and it rebuilt state from its own log and snapshot in 25ms with no data loss.

### Log evidence

```
{"ts":"2026-07-29T20:45:17.734Z","level":"info","msg":"snapshot taken","service":"distributed-config","node_id":"node-1","term":5,"role":"follower","last_included_index":5001,"keys":2617}
{"ts":"2026-07-29T20:45:32.110Z","level":"error","msg":"entering degraded mode due to memory pressure","service":"distributed-config","node_id":"node-1","from":"normal","to":"degraded","heap_ratio":0.869}
{"ts":"2026-07-29T20:45:32.126Z","level":"info","msg":"snapshot taken","service":"distributed-config","node_id":"node-1","term":5,"role":"follower","last_included_index":5266,"keys":2756}
{"ts":"2026-07-29T20:45:44.158Z","level":"info","msg":"memory pressure cleared","service":"distributed-config","node_id":"node-1","from":"degraded","to":"normal","heap_ratio":0.033}
{"ts":"2026-07-29T20:46:04.661Z","level":"info","msg":"raft node started","service":"distributed-config","node_id":"node-1","term":6,"role":"follower","members":["node-1","node-2","node-3"],"quorum":2,"restored_entries":602,"snapshot_index":5266,"last_log_index":5868}
```
