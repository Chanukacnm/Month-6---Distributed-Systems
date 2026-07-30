# Deployment manifests

## Status: reference material, not tested

Everything else in this repository is backed by measurement — the chaos report quotes numbers produced by running the system. **The manifests in this directory are not.** No Kubernetes cluster was available in the environment where this project was built, so `kubernetes/statefulset.yaml` has been reviewed for correctness but never applied.

Treat it as a starting point that encodes the deployment constraints Raft actually imposes, not as something to apply unread.

## What's here

| Path | Purpose |
|---|---|
| [`kubernetes/statefulset.yaml`](kubernetes/statefulset.yaml) | Headless Service, client Service, PodDisruptionBudget and StatefulSet for a 3-member cluster |

The tested deployment path is `docker-compose.yml` in the parent directory, which is what every measurement in this submission was taken against.

## Before applying

1. **Set the image** — `.spec.template.spec.containers[0].image` is `REPLACE_ME/...`.
2. **Set `storageClassName`** in `volumeClaimTemplates` to a durable class. `standard` is a placeholder.
3. **Read the comments.** Several settings look like boilerplate but are load-bearing:
   - `publishNotReadyAddresses: true` on the headless Service — without it the cluster cannot bootstrap, because readiness needs a quorum and a quorum needs DNS.
   - `podManagementPolicy: Parallel` — `OrderedReady` deadlocks on first install for the same reason.
   - `requiredDuringSchedulingIgnoredDuringExecution` anti-affinity — two members on one Kubernetes node means one node failure costs quorum.
   - Liveness on `/health`, not `/ready` — a member in a minority partition must **not** be restarted, because restarting it cannot restore quorum.
4. **Confirm `CHAOS_ENABLED=false`** is still set. The `/chaos/*` endpoints can partition a live cluster.
5. **Never share or clone a volume between members.** `/data/meta.json` is a member's vote history; two members with the same history can double-vote in one term.

## After applying

```bash
kubectl -n distributed-config rollout status statefulset/distributed-config

# Every member should agree on one leader, with healthy_members = 3
for i in 0 1 2; do
  kubectl -n distributed-config exec "distributed-config-$i" -- node -e \
    "fetch('http://127.0.0.1:8080/status').then(r=>r.json()).then(s=>console.log(s.node,s.role,'leader='+s.leader,'term='+s.term,'healthy='+s.healthy_members))"
done

# Chaos endpoints must be disabled
kubectl -n distributed-config exec distributed-config-0 -- node -e \
  "fetch('http://127.0.0.1:8080/chaos/state').then(r=>console.log('expect 403, got',r.status))"
```

Then work through the [post-deployment checklist](../../../README.md#post-deployment-checklist) in the top-level README.

## Not covered here

- **Authentication, authorisation and TLS.** The service has none. Front it with a service mesh, an authenticating gateway, or mTLS before anything can reach it.
- **Network policy.** Port 9080 must be restricted to the StatefulSet's own pods. Add a `NetworkPolicy`.
- **Backups.** `POST /admin/snapshot` returns a restorable document; schedule it as a `CronJob` and store the output off-cluster. See [runbook §7.3](../../../chanuka-month6-runbook.md#73-backup).
- **Prometheus scrape config.** The pods carry `prometheus.io/*` annotations, which suits an annotation-based scrape. For the Prometheus Operator, add a `ServiceMonitor` targeting the headless Service.
