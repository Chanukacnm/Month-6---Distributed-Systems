/**
 * Cross-node consistency verifier.
 *
 *   node scripts/verify-data.ts
 *
 * Referenced by the SRE runbook as the post-incident recovery gate. Exits
 * non-zero when the replicas disagree, so it can be used in CI or a pipeline.
 *
 * Checks:
 *  1. every node is reachable and reports a role
 *  2. exactly one leader, and every node agrees who it is
 *  3. every node reports an identical state-machine digest
 *  4. every node has applied the same Raft index
 *  5. replication lag is bounded
 *  6. a fresh write is visible on every replica (end-to-end replication proof)
 */

import { NODES, observeAll, sleep, waitUntil, type NodeStatus } from './lib/cluster.ts';
import { request } from './lib/http.ts';

type Finding = { check: string; detail: string; pass: boolean };

const LAG_THRESHOLD_ENTRIES = 10;

async function main(): Promise<void> {
  const findings: Finding[] = [];
  const observations = await observeAll(3000);
  const live = observations.filter((o) => o.status !== null);

  findings.push({
    check: 'all nodes reachable',
    detail: `${live.length}/${NODES.length} responded: ${observations.map((o) => `${o.id}=${o.status?.role ?? 'unreachable'}`).join(' ')}`,
    pass: live.length === NODES.length,
  });

  const leaders = live.filter((o) => o.status?.role === 'leader').map((o) => o.id);
  findings.push({
    check: 'exactly one leader',
    detail: leaders.length === 0 ? 'no leader' : leaders.join(', '),
    pass: leaders.length === 1,
  });

  const agreed = new Set(live.map((o) => (o.status as NodeStatus).leader));
  findings.push({
    check: 'all nodes agree on the leader',
    detail: [...agreed].map((l) => l ?? 'null').join(', '),
    pass: agreed.size === 1 && !agreed.has(null),
  });

  const terms = new Set(live.map((o) => (o.status as NodeStatus).term));
  findings.push({
    check: 'all nodes on the same term',
    detail: [...terms].join(', '),
    pass: terms.size === 1,
  });

  const digests = new Map(live.map((o) => [o.id, (o.status as NodeStatus).state.digest]));
  findings.push({
    check: 'state-machine digests identical',
    detail: [...digests.entries()].map(([id, digest]) => `${id}=${digest}`).join(' '),
    pass: new Set(digests.values()).size === 1,
  });

  const applied = new Map(live.map((o) => [o.id, (o.status as NodeStatus).last_applied]));
  findings.push({
    check: 'applied index identical',
    detail: [...applied.entries()].map(([id, index]) => `${id}=${index}`).join(' '),
    pass: new Set(applied.values()).size === 1,
  });

  const keyCounts = new Map(live.map((o) => [o.id, (o.status as NodeStatus).state.keys]));
  findings.push({
    check: 'key counts identical',
    detail: [...keyCounts.entries()].map(([id, keys]) => `${id}=${keys}`).join(' '),
    pass: new Set(keyCounts.values()).size === 1,
  });

  const leaderStatus = live.find((o) => o.status?.role === 'leader')?.status;
  const worstLag = Math.max(0, ...(leaderStatus?.peers.map((p) => p.lag_entries) ?? [0]));
  findings.push({
    check: `replication lag below ${LAG_THRESHOLD_ENTRIES} entries`,
    detail: leaderStatus ? leaderStatus.peers.map((p) => `${p.id}=${p.lag_entries}`).join(' ') : 'no leader to ask',
    pass: leaderStatus !== undefined && worstLag < LAG_THRESHOLD_ENTRIES,
  });

  // End-to-end replication proof: write once, read it back from every replica's
  // own local state rather than trusting the leader three times over.
  const probeKey = `verify/probe`;
  const probeValue = `probe-${Date.now()}`;
  const leaderNode = NODES.find((n) => n.id === leaders[0]);
  if (leaderNode) {
    const write = await request(`${leaderNode.url}/config/${probeKey}`, {
      method: 'PUT',
      body: { value: probeValue },
      timeoutMs: 5000,
    });
    findings.push({ check: 'probe write committed', detail: `HTTP ${write.status}`, pass: write.ok });

    if (write.ok) {
      let replicated = 0;
      try {
        await waitUntil(
          async () => {
            const results = await Promise.all(
              NODES.map((node) => request<{ value: string }>(`${node.url}/config/${probeKey}?consistency=stale`, { timeoutMs: 2000 })),
            );
            replicated = results.filter((r) => r.ok && r.body?.value === probeValue).length;
            return replicated === NODES.length;
          },
          { timeoutMs: 10_000, intervalMs: 100, description: 'the probe write to reach every replica' },
        );
      } catch {
        // fall through to the finding below
      }
      findings.push({
        check: 'probe write visible on every replica',
        detail: `${replicated}/${NODES.length} replicas hold the probe value`,
        pass: replicated === NODES.length,
      });
      await request(`${leaderNode.url}/config/${probeKey}`, { method: 'DELETE', timeoutMs: 5000 });
    }
  }

  const width = Math.max(...findings.map((f) => f.check.length));
  for (const finding of findings) {
    process.stdout.write(`${finding.pass ? 'PASS' : 'FAIL'}  ${finding.check.padEnd(width)}  ${finding.detail}\n`);
  }

  const failures = findings.filter((f) => !f.pass);
  process.stdout.write(`\n${findings.length - failures.length}/${findings.length} checks passed\n`);
  if (failures.length > 0) {
    process.stdout.write('cluster is NOT consistent - do not close the incident\n');
    process.exitCode = 1;
  } else {
    process.stdout.write('cluster is consistent\n');
  }
  await sleep(0);
}

main().catch((err: unknown) => {
  process.stderr.write(`verification failed: ${(err as Error).message}\n`);
  process.exit(1);
});
