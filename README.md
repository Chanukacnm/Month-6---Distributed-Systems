# Month 6 — Distributed Systems

A fault-tolerant distributed configuration service built on a from-scratch Raft implementation, with chaos-engineering evidence and production SRE documentation.

**Author:** Chanuka Nimsara Mathagadeera

---

## Contents

| Deliverable | What it is |
|---|---|
| [`chanuka-month6-prototype/`](chanuka-month6-prototype/) · [`.zip`](chanuka-month6-prototype.zip) | The system. 3-node Raft cluster, nginx LB, Prometheus + Grafana, 154 tests, chaos harness |
| [`chanuka-month6-chaos.md`](chanuka-month6-chaos.md) | Chaos engineering report — 5 experiments, measured results, 6 findings, recommendations |
| [`chanuka-month6-failover.md`](chanuka-month6-failover.md) | Failover architecture and 4 demonstrated scenarios with recovery times and integrity proofs |
| [`chanuka-month6-runbook.md`](chanuka-month6-runbook.md) | SRE runbook — SLOs, 19 alerts, 10 diagnosed failure modes, operational procedures |

**Start here:** the [prototype README](chanuka-month6-prototype/distributed-config/README.md) explains the architecture and design decisions.

### Headline results

| | |
|---|---|
| Unplanned leader failure | **1087 ms** to a new leader, **0 client errors** |
| Planned stepdown / rolling restart | **37 ms** / **153 ms** |
| Acknowledged writes lost | **0** of 4800+ per-replica checks, across 5 experiments |
| Stale linearizable reads | **0** |
| Two leaders in one term | **never** (~2400 role samples) |
| Steady state | write p99 78 ms · read p99 27 ms · 100% availability |
| Tests | 154 passing (110 unit, 44 integration) |

Chaos found **6 real defects** (all fixed and re-verified) and left **1 open finding** — load-balancer retries can cause a lost update, because the service has no request deduplication. See [Finding 1](chanuka-month6-chaos.md#finding-1).

---

## Part 1 — Viewing it locally

### A. Prerequisites

| Requirement | Why | Check |
|---|---|---|
| **Docker Desktop** with Compose v2 | Runs the 3-node cluster | `docker compose version` |
| **Node.js ≥ 22.18** *(optional)* | Only for the tests and the chaos/load harnesses. The cluster itself needs no local Node | `node --version` |
| ~1 GB free RAM | 3 nodes × 512 MB limit, plus Prometheus and Grafana | |
| Ports free | `8080–8083`, `9090`, `3000` | see [Troubleshooting](#troubleshooting) |

Node 22.18+ matters: the service runs TypeScript directly via native type stripping. On Node 22.17 or earlier it will not start.

### B. Read the documents first

The four `.md` files render best in:

- **VS Code** — open the folder and press `Ctrl+Shift+V` on any `.md` file for a side-by-side preview
- **GitHub / GitLab** — push the repo; all tables, diagrams and cross-links render natively
- **Any markdown viewer** — the files are plain CommonMark with GitHub-flavoured tables; no extensions required

Suggested reading order: prototype README (architecture) → failover (how it recovers) → chaos (what broke and what was measured) → runbook (how to operate it).

### C. Start the cluster

```bash
cd "chanuka-month6-prototype/distributed-config"
docker compose up -d --build
```

First run takes 1–2 minutes (pulls `node:22-alpine`, `nginx`, `prom/prometheus`, `grafana`). There is no `npm install` step — the service has zero runtime dependencies.

Watch it come up:

```bash
docker compose ps
```

Expect all six containers `Up`, with the three nodes `(healthy)`:

```
distributed-config-node-1       Up 12 seconds (healthy)
distributed-config-node-2       Up 12 seconds (healthy)
distributed-config-node-3       Up 12 seconds (healthy)
distributed-config-lb           Up 12 seconds (healthy)
distributed-config-prometheus   Up 12 seconds
distributed-config-grafana      Up 12 seconds
```

### D. Verify the cluster is actually consistent

This is the single most useful command in the repo. It runs 10 cross-node checks and exits non-zero on any failure.

```bash
node scripts/verify-data.ts
```

```
PASS  all nodes reachable                   3/3 responded: node-1=follower node-2=leader node-3=follower
PASS  exactly one leader                    node-2
PASS  all nodes agree on the leader         node-2
PASS  all nodes on the same term            23
PASS  state-machine digests identical       node-1=891ab779… node-2=891ab779… node-3=891ab779…
PASS  applied index identical               node-1=14195 node-2=14195 node-3=14195
PASS  key counts identical                  node-1=5285 node-2=5285 node-3=5285
PASS  replication lag below 10 entries      node-1=0 node-3=0
PASS  probe write committed                 HTTP 200
PASS  probe write visible on every replica  3/3 replicas hold the probe value

10/10 checks passed
cluster is consistent
```

No Node installed? Use the HTTP endpoint instead:

```bash
curl -s localhost:8080/status | jq '{leader, nodes, healthy, term, healthy_members, quorum_size}'
```

### E. Use the API

| URL | What |
|---|---|
| **http://localhost:8080** | Load balancer — **use this**. Any node accepts any request |
| http://localhost:8081 / :8082 / :8083 | node-1 / node-2 / node-3 directly, for inspection |

```bash
# Write (forwarded internally to the leader — you don't need to know who it is)
curl -s -XPUT localhost:8080/config/feature/dark-mode \
  -H 'content-type: application/json' -d '{"value":"enabled"}' | jq

# Read it back linearizably from every node — all three return the same value
for port in 8081 8082 8083; do curl -s "localhost:$port/config/feature/dark-mode" | jq -c; done

# List by prefix
curl -s 'localhost:8080/config?prefix=feature/' | jq

# Cluster state (answered locally, so it works even without quorum)
curl -s localhost:8080/status | jq

# Replication progress per follower
curl -s localhost:8082/admin/replication-status | jq

# An explicitly stale read — note "consistency":"stale" in the response
curl -s 'localhost:8083/config/feature/dark-mode?consistency=stale' | jq

# Delete
curl -s -XDELETE localhost:8080/config/feature/dark-mode | jq
```

Full API reference: [prototype README → API](chanuka-month6-prototype/distributed-config/README.md#api).

### F. View the observability stack

| Tool | URL | Login |
|---|---|---|
| **Grafana dashboard** | http://localhost:3000/d/distributed-config | anonymous viewer — no login needed (`admin`/`admin` to edit) |
| **Prometheus** | http://localhost:9090 | none |
| Prometheus alert rules | http://localhost:9090/alerts | 19 rules in 4 groups |
| Prometheus targets | http://localhost:9090/targets | should show 3/3 up |
| Raw metrics from one node | http://localhost:8081/metrics | none |

In Grafana, the panel to watch is **"Role by node"** — a failover renders as one line dropping to 0 and another rising to 1. Set the time range to `Last 15 minutes` and refresh to `5s`.

Useful Prometheus queries to paste into http://localhost:9090/graph:

```promql
sum(raft_is_leader)                                   # must be exactly 1
raft_role                                             # role timeline per node
raft_healthy_members                                  # 3 = healthy, 2 = survivable, <2 = outage
max(raft_replication_lag_entries)                     # follower catch-up
sum(increase(raft_leader_changes_total[1h]))          # leader churn
histogram_quantile(0.99, sum by (le) (rate(config_request_duration_seconds_bucket{method="PUT"}[5m])))
```

### G. Run the tests

```bash
npm install          # dev-only: typescript + @types/node
npm run typecheck
npm test             # 110 unit + 44 integration
```

The integration tests spin up their own in-process and HTTP clusters on ports `18400+`, so they do not touch the Docker cluster. Run them on an otherwise idle machine — they drive real timers with a 150–300 ms election timeout, so heavy CPU contention can cause a spurious timing failure.

### H. Measure the baseline

```bash
node scripts/load.ts --duration 60
```

Prints a latency/availability table and exits non-zero if any SLO is breached (write p99 < 100 ms, read p99 < 50 ms, availability ≥ 99.9%). Expect write p99 in the 40–110 ms range on Docker Desktop — that variance is fsync on the virtiofs volume, not consensus, and is discussed in the [chaos report](chanuka-month6-chaos.md#a-caveat-about-the-write-latency-baseline).

### I. Watch a failover happen

The most convincing thing you can do in 30 seconds. Open Grafana's "Role by node" panel first, then:

```bash
# Terminal 1 — continuous load so you can see the client impact (or lack of it)
node scripts/load.ts --duration 60

# Terminal 2 — find the leader and kill it outright
LEADER=$(curl -s localhost:8080/status | jq -r .leader)
echo "killing $LEADER"
docker kill "distributed-config-$LEADER"

# Watch the new leader appear
watch -n 1 'curl -s localhost:8080/status | jq "{leader,term,healthy_members}"'

# The data is still there, and the load test should report 0 errors
curl -s localhost:8080/config/feature/dark-mode | jq
node scripts/verify-data.ts

# Bring it back — it rejoins as a follower and catches up automatically
docker start "distributed-config-$LEADER"
node scripts/verify-data.ts
```

On Windows PowerShell, replace `watch -n 1 '...'` with:

```powershell
while ($true) { (Invoke-WebRequest -UseBasicParsing http://localhost:8080/status).Content | ConvertFrom-Json | Select-Object leader,term,healthy_members; Start-Sleep 1 }
```

### J. Run the full chaos suite

```bash
node scripts/chaos.ts            # all 5 experiments, ~6 minutes
node scripts/chaos.ts 1 3        # just a couple
node scripts/collate-results.ts  # rebuild results/chaos-summary.md from all runs
```

Results land in `results/` as `experiment-<n>.json` (phases, checks, measurements, log evidence) plus a human-readable `chaos-summary.md`. The suite manipulates containers (`docker kill`, `pause`, `network disconnect`, `update --memory`) and restores the cluster between experiments.

```bash
node scripts/failover-demo.ts    # planned stepdown + graceful restart scenarios
```

### K. Inspect what's on disk

Each node's Raft state lives in its own Docker volume:

```bash
docker volume ls | grep distributed-config
docker exec distributed-config-node-1 ls -la /data
docker exec distributed-config-node-1 head -c 400 /data/log.jsonl; echo
docker exec distributed-config-node-1 cat /data/meta.json; echo
```

`meta.json` holds the node's term and vote history — this is why a data directory must never be copied between nodes.

### L. Logs

```bash
docker compose logs -f node-1
docker compose logs --since 10m | grep -E 'became leader|became follower|campaigning|lost contact with quorum|degraded'
```

Logs are one JSON object per line, and every consensus line carries `node_id`, `term` and `role` — which is what makes the chaos transcripts reconstructable:

```json
{"ts":"2026-07-29T20:59:09.737Z","level":"warn","msg":"became leader","node_id":"node-2","term":15,"role":"leader","last_log_index":10572}
```

### M. Tear down

```bash
docker compose stop            # keep the data
docker compose down            # remove containers, keep volumes
docker compose down -v         # remove volumes too — full reset
```

### Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `failed to connect to the docker API` | Docker Desktop not running | Start Docker Desktop, wait for the whale icon to settle |
| `port is already allocated` | Something else on 8080/3000/9090 | Change the left-hand side of the port mappings in `docker-compose.yml` (e.g. `'18080:80'`) |
| `ERR_UNSUPPORTED_TYPESCRIPT_SYNTAX` running a script | Node < 22.18 | Upgrade Node, or run the harnesses inside a container |
| Nodes healthy but no leader | Peers cannot reach each other on `:9080` | `docker compose logs | grep -i election`; then [runbook Issue 1](chanuka-month6-runbook.md#issue-1-leader-not-elected) |
| `503 NO_QUORUM` on every write | 2 of 3 nodes down — correct behaviour | `docker compose ps`; start a node. [runbook Issue 5](chanuka-month6-runbook.md#issue-5-quorum-loss) |
| An integration test fails once | Timing test under CPU contention | Re-run on an idle machine |
| Grafana shows "No data" | Prometheus hasn't scraped yet | Wait 10 s; check http://localhost:9090/targets |
| Chaos script hangs | A container left paused/disconnected | `docker unpause`, `docker network connect --alias node-1 config-net distributed-config-node-1`, then re-run |

---

## Part 2 — Running it in a hosted environment

> ### Read this before deploying anywhere real
>
> This is a prototype and it is **not** production-ready as shipped. Three things must change:
>
> 1. **`CHAOS_ENABLED=false`.** The `/chaos/*` endpoints can partition a live cluster and allocate memory until the process dies. Anyone who can reach port 8080 can use them.
> 2. **There is no authentication or authorisation.** Anyone who can reach the client port can read and write any key and call `/admin/*`. Put it behind mTLS, a service mesh, or an authenticating gateway — and never expose it to the internet.
> 3. **The Raft port (`9080`) must be private.** Restrict it to the cluster's own members with a security group / network policy. It has no auth at all.
>
> The full pre-flight list is in the [runbook](chanuka-month6-runbook.md#production-hardening-checklist).

### Three rules that decide whether your deployment is actually fault-tolerant

Everything else is detail; these three are the difference between a real cluster and a cluster-shaped thing:

1. **One node per failure domain.** Three nodes on one host survives zero host failures. Spread them across hosts, then across availability zones.
2. **Each node needs its own durable volume, and volumes are never shared or cloned.** `/data/meta.json` is the node's vote history. Two members with the same `meta.json` can double-vote in the same term — the one way to genuinely break consensus safety. Provision empty volumes and let Raft replicate.
3. **Peer addresses must be stable across restarts.** `CLUSTER_PEERS` is static in this build (no joint consensus), so a node that comes back at a different address is invisible to the others until every member is reconfigured and restarted.

### Option A — Single VM with Docker Compose

Fine for a demo, a staging environment, or an internal tool. **Not fault-tolerant**: the VM is a single point of failure, so you get consistency and durability but not availability.

```bash
# On the VM (Ubuntu 22.04+, 2 vCPU / 4 GB is comfortable)
sudo apt-get update && sudo apt-get install -y docker.io docker-compose-v2 git
sudo usermod -aG docker "$USER" && newgrp docker

git clone <your-repo> && cd "Month 6 - Distributed Systems/chanuka-month6-prototype/distributed-config"

# Harden before starting
export CHAOS_ENABLED=false
export LOG_LEVEL=info

docker compose up -d --build
node scripts/verify-data.ts   # or: curl -s localhost:8080/status | jq
```

Then:

- **Do not publish 8081–8083 or 9090/3000 publicly.** Bind them to localhost by changing the mappings to `'127.0.0.1:8081:8080'` and reach them over an SSH tunnel: `ssh -L 3000:localhost:3000 -L 9090:localhost:9090 user@host`.
- Publish only the load balancer, behind a TLS-terminating reverse proxy that authenticates.

### Option B — Three VMs, one node each *(the correct minimal shape)*

Each node runs on its own host, so any single host can die. This is the smallest deployment that delivers what the chaos report measured.

**1. Provision** three VMs in different availability zones with stable private DNS names, e.g. `cfg-1.internal`, `cfg-2.internal`, `cfg-3.internal`. Attach a dedicated persistent disk to each, mounted at `/var/lib/distributed-config`.

**2. Firewall.** Port `9080` open **only** between the three hosts. Port `8080` open only to your load balancer.

**3. On each host**, create `.env` — identical except `NODE_ID` and `NODE_ADVERTISE`:

```bash
# /opt/distributed-config/.env   (on cfg-1)
NODE_ID=node-1
NODE_ADVERTISE=cfg-1.internal:9080
CLUSTER_PEERS=node-1=cfg-1.internal:9080,node-2=cfg-2.internal:9080,node-3=cfg-3.internal:9080

# Every member publishes 8080, so the client addresses can be derived. Set this
# explicitly only if members use DIFFERENT client ports (see the note below).
# CLUSTER_API_PEERS=node-1=cfg-1.internal:8080,node-2=cfg-2.internal:8080,node-3=cfg-3.internal:8080

DATA_DIR=/data
CHAOS_ENABLED=false
LOG_LEVEL=info
RAFT_FSYNC=true
```

**4. Run one node per host:**

```bash
docker run -d --name distributed-config \
  --restart unless-stopped \
  --env-file /opt/distributed-config/.env \
  -p 8080:8080 \
  -p 9080:9080 \
  -v /var/lib/distributed-config:/data \
  --memory=512m --memory-swap=512m \
  -e NODE_OPTIONS=--max-old-space-size=256 \
  -e UV_THREADPOOL_SIZE=16 \
  distributed-config-node:latest
```

**5. Verify** from anywhere that can reach the nodes:

```bash
for h in cfg-1 cfg-2 cfg-3; do
  echo -n "$h: "; curl -s "http://$h.internal:8080/status" | jq -c '{node,role,term,leader,healthy_members}'
done
```

> **The `CLUSTER_API_PEERS` gotcha.** When a node has to forward a write to the leader, it derives the leader's *client* address from the peer host plus **its own** `apiPort`. That is correct when every member publishes the same client port. If members share a host on different ports — the classic "3 nodes on one VM" layout — a node will forward to itself and answer `421`. Set `CLUSTER_API_PEERS` explicitly in that case. It is validated at boot, so a list that doesn't cover every member fails fast rather than misbehaving later.

**6. Load balancer.** Point it at all three nodes on `:8080`. Adapt [`nginx/nginx.conf`](chanuka-month6-prototype/distributed-config/nginx/nginx.conf) — read its comments first, they document two measured failure modes. Strongly prefer a balancer with **active health checks against `GET /ready`** (Envoy, HAProxy, an ALB, nginx Plus): `/ready` returns 503 only while a node genuinely cannot serve, and active probing avoids both problems the bundled passive configuration works around ([Findings 2 and 3](chanuka-month6-chaos.md#finding-2)).

**7. Monitoring.** Point your existing Prometheus at `<host>:8080/metrics` for all three nodes and load [`prometheus/alerts.yml`](chanuka-month6-prototype/distributed-config/prometheus/alerts.yml) — 19 rules, each annotated with the runbook section that handles it. Import [`grafana/dashboards/distributed-config.json`](chanuka-month6-prototype/distributed-config/grafana/dashboards/distributed-config.json).

### Option C — Kubernetes

Raft needs stable network identity and per-pod storage, which is exactly what a **StatefulSet** with a **headless Service** provides. A Deployment will not work: pod names and addresses must survive restarts.

A reference manifest is included at [`deploy/kubernetes/statefulset.yaml`](chanuka-month6-prototype/distributed-config/deploy/kubernetes/statefulset.yaml).

**It is reference material, not tested** — no Kubernetes cluster was available in this environment, so unlike everything else in this submission it carries no measured evidence. Review it before applying.

```bash
cd chanuka-month6-prototype/distributed-config

# Build and push the image to a registry your cluster can pull from
docker build -t <registry>/distributed-config-node:1.0.0 ./node
docker push <registry>/distributed-config-node:1.0.0

# Set the image, then apply
kubectl create namespace distributed-config
kubectl -n distributed-config apply -f deploy/kubernetes/statefulset.yaml
kubectl -n distributed-config rollout status statefulset/distributed-config

# Verify
kubectl -n distributed-config exec distributed-config-0 -- \
  node -e "fetch('http://127.0.0.1:8080/status').then(r=>r.json()).then(s=>console.log(s.leader,s.role,s.healthy_members))"
```

What the manifest gets right, and why each matters:

| Setting | Reason |
|---|---|
| `StatefulSet` + headless `Service` | Stable DNS: `distributed-config-0.distributed-config.<ns>.svc.cluster.local` |
| `volumeClaimTemplates` | One PVC per pod. Never a shared volume — see rule 2 above |
| `podAntiAffinity` | One node per Kubernetes node, so a node failure costs one member |
| `podManagementPolicy: Parallel` | All three start together. `OrderedReady` deadlocks: pod 0 waits for readiness, and readiness needs a quorum that needs pods 1 and 2 |
| Liveness = `/health`, readiness = `/ready` | `/health` never depends on quorum, so a member in a minority partition is **not** restarted — restarting it cannot restore quorum |
| `terminationGracePeriodSeconds: 30` | Lets the `SIGTERM` hook transfer leadership (~150 ms) instead of being killed mid-term |
| `maxUnavailable: 1` PodDisruptionBudget | Stops a node drain taking two members at once |
| `CHAOS_ENABLED: "false"` | Not optional |

**Rolling updates.** `updateStrategy: RollingUpdate` replaces pods highest-ordinal-first, one at a time, waiting for readiness. Combined with the leadership-transfer shutdown hook that gives a rolling restart with no measurable write interruption ([Failover Scenario 3](chanuka-month6-failover.md#33-scenario-3--graceful-restart-rolling-deploy): 153 ms handover, 0 errors). Verify between pods:

```bash
kubectl -n distributed-config exec distributed-config-0 -- \
  node -e "fetch('http://127.0.0.1:8080/status').then(r=>r.json()).then(s=>console.log(s.healthy_members))"
```

### Post-deployment checklist

Run these in order; do not skip the first one.

- [ ] `CHAOS_ENABLED=false` on every node — confirm: `curl -s <host>:8080/chaos/state` returns `403`
- [ ] `/status` reachable on all members; exactly one leader; all agree on leader and term
- [ ] All members report identical `state.digest` and `last_applied`
- [ ] Replication lag < 10 entries for every follower
- [ ] Members are in different failure domains (verify, don't assume)
- [ ] Each member has its own volume; none was copied from another
- [ ] Port 9080 unreachable from outside the cluster
- [ ] Client port behind TLS + authentication
- [ ] Prometheus scraping all members; alert rules loaded; alerts routed to a real destination
- [ ] Grafana dashboard imported; default credentials changed
- [ ] Backup scheduled and a **restore rehearsed** ([runbook §7.3–7.4](chanuka-month6-runbook.md#73-backup))
- [ ] Load test passes against production storage: `node scripts/load.ts --url https://<host> --duration 120`
- [ ] Write-latency SLO re-derived against production storage ([Finding 6](chanuka-month6-chaos.md#finding-6))
- [ ] On-call rotation and escalation contacts filled into the runbook's placeholders
- [ ] Team briefed on [Finding 1](chanuka-month6-chaos.md#finding-1) — the lost-update limitation — and on [runbook Issue 9](chanuka-month6-runbook.md#issue-9-reported-lost-update--a-write-silently-superseded)

### Scaling notes

- **Writes scale vertically only.** Every write goes through one leader. A bigger leader or fewer writes are the levers; adding nodes does not help. This is inherent to a single Raft group — sharding across groups would be the next step.
- **Reads scale horizontally only if you accept staleness.** `?consistency=stale` is served locally by any node and is sub-millisecond. Default reads use ReadIndex and cost one round trip to a quorum, so they do not scale by adding members.
- **Prefer 3 or 5 members, never 4.** Quorum of 4 is 3 — the same as for 5 — so an even count adds cost without adding fault tolerance. Go to 5 only if you need to survive two simultaneous failures; it also makes every write wait for a third acknowledgement.
- **Adding or removing a member requires a rolling restart** of all members, because membership is static ([runbook §7.1](chanuka-month6-runbook.md#71-scaling-up-adding-a-member)). Do it in a maintenance window: going 3 → 5 raises quorum from 2 to 3, so the cluster is briefly *less* tolerant of a single failure during the transition.
