/**
 * Consensus-level integration tests.
 *
 * Each test asserts one of the Raft safety or liveness properties the service
 * depends on, using the in-memory transport so failures are injected exactly
 * rather than approximately.
 */

import assert from 'node:assert/strict';
import { afterEach, describe, it } from 'node:test';
import { InProcessCluster, sleep, waitFor } from './harness.ts';
import { NotLeaderError } from '../../node/src/consensus/types.ts';

let cluster: InProcessCluster | null = null;

afterEach(async () => {
  if (cluster) {
    await cluster.stop();
    cluster = null;
  }
});

describe('leader election', () => {
  it('elects exactly one leader from a cold start', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    assert.ok(leader.id.startsWith('node-'));

    // Every member must agree on the identity of the leader.
    await waitFor(
      () => [...cluster!.members.values()].every((m) => m.raft.status().leaderId === leader.id),
      { description: 'all members to agree on the leader' },
    );
    assert.equal(cluster.leaders().length, 1);
  });

  it('never has two leaders in the same term', async () => {
    cluster = await InProcessCluster.create({ size: 5 });
    const seen = new Map<number, string>();
    // Sample aggressively while the cluster churns through elections.
    for (let i = 0; i < 200; i++) {
      for (const member of cluster.members.values()) {
        const status = member.raft.status();
        if (status.role !== 'leader') continue;
        const existing = seen.get(status.term);
        if (existing !== undefined) {
          assert.equal(existing, status.nodeId, `two leaders in term ${status.term}: ${existing} and ${status.nodeId}`);
        }
        seen.set(status.term, status.nodeId);
      }
      await sleep(5);
    }
    assert.ok(seen.size >= 1, 'at least one term should have had a leader');
  });

  it('elects a new leader within the failure-detection budget after a crash', async () => {
    cluster = await InProcessCluster.create();
    const first = await cluster.waitForLeader();

    const killedAt = Date.now();
    await cluster.kill(first.id);
    const second = await cluster.waitForLeaderOtherThan(first.id, 5000);
    const elapsed = Date.now() - killedAt;

    assert.notEqual(second.id, first.id);
    // electionTimeoutMax (300ms) + one round trip, with generous head-room for
    // CI scheduling noise. The Docker cluster budget is asserted separately.
    assert.ok(elapsed < 3000, `failover took ${elapsed}ms, expected well under 3000ms`);
  });

  it('keeps the surviving majority writable after a single failure', async () => {
    cluster = await InProcessCluster.create();
    const first = await cluster.waitForLeader();
    await first.raft.propose({ op: 'set', key: 'before', value: '1' }, { timeoutMs: 2000 });

    await cluster.kill(first.id);
    const second = await cluster.waitForLeaderOtherThan(first.id);
    await second.raft.propose({ op: 'set', key: 'after', value: '2' }, { timeoutMs: 2000 });

    assert.equal(second.store.get('before')?.value, '1', 'committed data survived the failover');
    assert.equal(second.store.get('after')?.value, '2');
  });

  it('cannot elect a leader without a quorum', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    const followers = cluster.ids.filter((id) => id !== leader.id);

    await cluster.kill(followers[0] as string);
    await cluster.kill(followers[1] as string);

    // The surviving node must give up leadership: CheckQuorum sees no majority.
    await waitFor(() => !leader.raft.isLeader(), { timeoutMs: 3000, description: 'the isolated leader to step down' });
    await sleep(600);
    assert.equal(cluster.leaders().length, 0, 'a single node out of three must not lead');
  });

  it('rejects writes on followers with a leader hint', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    const follower = cluster.ids.find((id) => id !== leader.id) as string;
    // The hint only exists once the follower has seen a heartbeat from the
    // leader, which is what a client-facing redirect depends on.
    await waitFor(() => cluster!.member(follower).raft.status().leaderId === leader.id, {
      description: 'the follower to learn the leader identity',
    });

    await assert.rejects(
      cluster.member(follower).raft.propose({ op: 'set', key: 'k', value: 'v' }, { timeoutMs: 500 }),
      (err: unknown) => err instanceof NotLeaderError && err.leaderId === leader.id,
    );
  });

  it('pre-vote stops a rejoining minority node from disrupting a healthy leader', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    const isolated = cluster.ids.find((id) => id !== leader.id) as string;
    const other = cluster.ids.find((id) => id !== leader.id && id !== isolated) as string;

    // Isolate one follower; the remaining two keep a quorum and keep working.
    cluster.partition([isolated], [leader.id, other]);
    await sleep(800);

    const termWhileIsolated = cluster.member(isolated).raft.status().term;
    const leaderTerm = leader.raft.status().term;
    assert.equal(leader.raft.isLeader(), true, 'the majority keeps its leader');

    cluster.heal();
    await sleep(500);

    // The rejoining node must not have forced a new term on the cluster.
    assert.equal(leader.raft.isLeader(), true, 'the leader survived the rejoin');
    assert.equal(leader.raft.status().term, leaderTerm, 'no term change was forced by the rejoining node');
    assert.ok(
      cluster.member(isolated).raft.status().term >= termWhileIsolated,
      'the isolated node converged on the cluster term',
    );
  });

  it('transfers leadership on request without an election timeout', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    await leader.raft.propose({ op: 'set', key: 'k', value: 'v' }, { timeoutMs: 2000 });

    const startedAt = Date.now();
    const target = await leader.raft.transferLeadership({ timeoutMs: 2000 });
    const next = await cluster.waitForLeaderOtherThan(leader.id, 3000);
    const elapsed = Date.now() - startedAt;

    assert.equal(next.id, target, 'the nominated target became leader');
    assert.ok(elapsed < 500, `planned handover took ${elapsed}ms, expected under one election timeout`);
    assert.equal(leader.raft.isLeader(), false);
  });
});

describe('log replication', () => {
  it('replicates committed writes to every follower', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();

    for (let i = 0; i < 25; i++) {
      await leader.raft.propose({ op: 'set', key: `k${i}`, value: `v${i}` }, { timeoutMs: 2000 });
    }
    await cluster.waitForConvergence();

    for (const member of cluster.members.values()) {
      assert.equal(member.store.size(), 25, `${member.id} applied all 25 keys`);
      assert.equal(member.store.get('k24')?.value, 'v24');
    }
  });

  it('commits concurrent proposals exactly once and in a single total order', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();

    const results = await Promise.all(
      Array.from({ length: 50 }, (_, i) => leader.raft.propose({ op: 'set', key: `c${i}`, value: String(i) }, { timeoutMs: 3000 })),
    );
    const indices = results.map((r) => r.index).sort((a, b) => a - b);
    assert.equal(new Set(indices).size, 50, 'every proposal received a distinct log index');
    assert.equal(indices.at(-1)! - indices[0]!, 49, 'indices are contiguous, so nothing was lost or duplicated');

    await cluster.waitForConvergence();
    assert.equal(new Set([...cluster.digests().values()]).size, 1);
  });

  it('brings a restarted node back to the same state from its own disk plus the leader', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    const follower = cluster.ids.find((id) => id !== leader.id) as string;

    for (let i = 0; i < 10; i++) {
      await leader.raft.propose({ op: 'set', key: `k${i}`, value: `v${i}` }, { timeoutMs: 2000 });
    }
    await cluster.waitForConvergence();
    const expected = leader.store.digest();

    await cluster.kill(follower);
    // Writes continue while the follower is down.
    for (let i = 10; i < 20; i++) {
      await cluster.member(leader.id).raft.propose({ op: 'set', key: `k${i}`, value: `v${i}` }, { timeoutMs: 2000 });
    }
    assert.notEqual(cluster.member(leader.id).store.digest(), expected);

    const restarted = await cluster.restart(follower);
    await waitFor(() => restarted.store.digest() === cluster!.member(leader.id).store.digest(), {
      timeoutMs: 5000,
      description: 'the restarted node to catch up',
    });
    assert.equal(restarted.store.size(), 20);
  });

  it('overwrites an uncommitted divergent suffix on a rejoining node', async () => {
    cluster = await InProcessCluster.create({ size: 5 });
    const leader = await cluster.waitForLeader();
    await leader.raft.propose({ op: 'set', key: 'shared', value: 'yes' }, { timeoutMs: 2000 });
    await cluster.waitForConvergence();

    const others = cluster.ids.filter((id) => id !== leader.id);
    const minority = others.slice(0, 2);
    const majority = [leader.id, ...others.slice(2)];

    // Split 2 | 3. The old leader may be on either side; the majority always
    // makes progress, and the minority must never commit anything.
    cluster.partition(minority, majority);
    await sleep(900);

    const majorityLeader = [...cluster.members.values()].find((m) => majority.includes(m.id) && m.raft.isLeader());
    assert.ok(majorityLeader, 'the 3-node side elected a leader');
    for (let i = 0; i < 5; i++) {
      await majorityLeader.raft.propose({ op: 'set', key: `maj${i}`, value: 'committed' }, { timeoutMs: 2000 });
    }

    for (const id of minority) {
      assert.equal(cluster.member(id).raft.isLeader(), false, `${id} must not lead a 2-node minority`);
      assert.equal(cluster.member(id).store.get('maj0'), undefined, 'minority saw no committed majority writes');
    }

    cluster.heal();
    await cluster.waitForConvergence(8000);
    const digests = [...cluster.digests().values()];
    assert.equal(new Set(digests).size, 1, 'the whole cluster reconverged after healing');
    for (const id of minority) {
      assert.equal(cluster.member(id).store.get('maj0')?.value, 'committed');
    }
  });
});

describe('linearizability', () => {
  it('serves read-your-writes through the leader', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();

    for (let i = 0; i < 20; i++) {
      await leader.raft.propose({ op: 'set', key: 'counter', value: String(i) }, { timeoutMs: 2000 });
      await leader.raft.readIndex({ timeoutMs: 2000 });
      assert.equal(leader.store.get('counter')?.value, String(i));
      assert.equal(leader.store.get('counter')?.version, i + 1);
    }
  });

  it('refuses a linearizable read on a follower', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    const follower = cluster.ids.find((id) => id !== leader.id) as string;
    await assert.rejects(
      cluster.member(follower).raft.readIndex({ timeoutMs: 500 }),
      (err: unknown) => err instanceof NotLeaderError,
    );
  });

  it('a leader isolated in a minority stops serving linearizable reads', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    await leader.raft.propose({ op: 'set', key: 'k', value: 'old' }, { timeoutMs: 2000 });

    const followers = cluster.ids.filter((id) => id !== leader.id);
    cluster.partition([leader.id], followers);

    // Either the ReadIndex quorum check fails, or CheckQuorum has already made
    // this node a follower. Both outcomes are correct; a stale success is not.
    await assert.rejects(
      leader.raft.readIndex({ timeoutMs: 1000 }),
      (err: unknown) => {
        const code = (err as { code?: string }).code;
        return code === 'NO_QUORUM' || code === 'NOT_LEADER' || code === 'TIMEOUT';
      },
    );

    // Meanwhile the majority elects a new leader and keeps serving reads.
    const survivor = await waitFor(
      () => [...cluster!.members.values()].some((m) => followers.includes(m.id) && m.raft.isLeader()),
      { timeoutMs: 3000, description: 'the majority to elect a new leader' },
    ).then(() => [...cluster!.members.values()].find((m) => followers.includes(m.id) && m.raft.isLeader())!);

    const readIndex = await survivor.raft.readIndex({ timeoutMs: 2000 });
    assert.ok(readIndex > 0);
    assert.equal(survivor.store.get('k')?.value, 'old');
  });

  it('a write that cannot reach a quorum fails rather than silently succeeding', async () => {
    cluster = await InProcessCluster.create();
    const leader = await cluster.waitForLeader();
    const followers = cluster.ids.filter((id) => id !== leader.id);
    cluster.partition([leader.id], followers);

    await assert.rejects(leader.raft.propose({ op: 'set', key: 'lost', value: 'x' }, { timeoutMs: 700 }), (err: unknown) => {
      const code = (err as { code?: string }).code;
      return code === 'TIMEOUT' || code === 'NOT_LEADER' || code === 'LEADERSHIP_LOST';
    });

    cluster.heal();
    const newLeader = await cluster.waitForLeader(6000);
    await newLeader.raft.readIndex({ timeoutMs: 2000 });
    // The failed write must not appear anywhere in the cluster.
    for (const member of cluster.members.values()) {
      assert.equal(member.store.get('lost'), undefined, `${member.id} must not hold the uncommitted write`);
    }
  });
});

describe('snapshots and compaction', () => {
  it('compacts the log and catches a lagging node up via InstallSnapshot', async () => {
    cluster = await InProcessCluster.create({ timing: { snapshotThresholdEntries: 20 } });
    const leader = await cluster.waitForLeader();
    const lagging = cluster.ids.find((id) => id !== leader.id) as string;

    // Take the follower down, write past the compaction threshold, snapshot.
    await cluster.kill(lagging);
    for (let i = 0; i < 60; i++) {
      await leader.raft.propose({ op: 'set', key: `k${i}`, value: `v${i}` }, { timeoutMs: 3000 });
    }
    await leader.raft.takeSnapshot();
    assert.ok(leader.raft.status().snapshotIndex > 0, 'the leader compacted its log');

    const restarted = await cluster.restart(lagging);
    await waitFor(() => restarted.store.size() === 60, {
      timeoutMs: 8000,
      description: 'the lagging node to be restored from a snapshot',
    });
    assert.equal(restarted.store.digest(), leader.store.digest());
    assert.ok(restarted.raft.status().snapshotIndex > 0, 'the follower installed the snapshot');
  });

  it('a restored snapshot survives a restart of the whole node', async () => {
    cluster = await InProcessCluster.create({ timing: { snapshotThresholdEntries: 10 } });
    const leader = await cluster.waitForLeader();
    for (let i = 0; i < 30; i++) {
      await leader.raft.propose({ op: 'set', key: `k${i}`, value: `v${i}` }, { timeoutMs: 3000 });
    }
    await leader.raft.takeSnapshot();
    const expected = leader.store.digest();

    await cluster.kill(leader.id);
    const restarted = await cluster.restart(leader.id);
    assert.equal(restarted.store.digest(), expected, 'state was recovered from the on-disk snapshot');
    assert.equal(restarted.store.size(), 30);
  });
});
