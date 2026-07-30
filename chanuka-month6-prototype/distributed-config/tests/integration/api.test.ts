/**
 * End-to-end REST API tests against a real 3-node HTTP cluster with the
 * file-backed storage engine. These cover the contract a client actually sees:
 * status codes, leader forwarding, consistency modes and the admin surface.
 */

import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import { HttpCluster, sleep, waitFor } from './harness.ts';

let cluster: HttpCluster;

type StatusBody = {
  leader: string | null;
  nodes: string[];
  healthy: boolean;
  role: string;
  term: number;
  quorum_size: number;
  commit_index: number;
  peers: Array<{ id: string; lag_entries: number; reachable: boolean }>;
  circuit_breakers: Record<string, { state: string }>;
  state: { digest: string; keys: number };
};

type WriteBody = { success: boolean; leader: string; version: number; raft_index: number; value: string };
type ReadBody = { value: string; version: number; consistency: string; read_index: number; node: string };

before(async () => {
  cluster = await HttpCluster.create({ basePort: 18500 });
  await cluster.leaderId();
});

after(async () => {
  await cluster.stop();
});

const followerOf = async (leader: string): Promise<string> => cluster.ids.find((id) => id !== leader) as string;

describe('GET /status', () => {
  it('returns the specified fields plus operational detail', async () => {
    const leader = await cluster.leaderId();
    const { status, body } = await cluster.request<StatusBody>(leader, 'GET', '/status');
    assert.equal(status, 200);
    assert.equal(body.leader, leader);
    assert.deepEqual([...body.nodes].sort(), ['node-1', 'node-2', 'node-3']);
    assert.equal(body.healthy, true);
    assert.equal(body.role, 'leader');
    assert.equal(body.quorum_size, 2);
    assert.equal(body.peers.length, 2);
  });

  it('is answerable from a follower without contacting the leader', async () => {
    const leader = await cluster.leaderId();
    const follower = await followerOf(leader);
    const { status, body } = await cluster.request<StatusBody>(follower, 'GET', '/status');
    assert.equal(status, 200);
    assert.equal(body.role, 'follower');
    assert.equal(body.leader, leader);
  });
});

describe('health and readiness', () => {
  it('/health reports liveness on every node', async () => {
    for (const id of cluster.ids) {
      const { status, body } = await cluster.request<{ status: string; node: string }>(id, 'GET', '/health');
      assert.equal(status, 200);
      assert.equal(body.status, 'ok');
      assert.equal(body.node, id);
    }
  });

  it('/ready reports readiness once a leader is known', async () => {
    for (const id of cluster.ids) {
      const { status, body } = await cluster.request<{ ready: boolean }>(id, 'GET', '/ready');
      assert.equal(status, 200);
      assert.equal(body.ready, true);
    }
  });

  it('/metrics exposes Prometheus consensus metrics', async () => {
    const leader = await cluster.leaderId();
    const response = await fetch(`${cluster.member(leader).apiUrl}/metrics`);
    assert.equal(response.status, 200);
    assert.match(response.headers.get('content-type') ?? '', /text\/plain/);
    const text = await response.text();
    for (const metric of ['raft_current_term', 'raft_is_leader', 'raft_commit_index', 'config_requests_total']) {
      assert.match(text, new RegExp(metric), `expected ${metric}`);
    }
  });
});

describe('PUT /config/{key}', () => {
  it('commits a write on the leader and reports the leader identity', async () => {
    const leader = await cluster.leaderId();
    const { status, body } = await cluster.request<WriteBody>(leader, 'PUT', '/config/service/timeout', { value: '30s' });
    assert.equal(status, 200);
    assert.equal(body.success, true);
    assert.equal(body.leader, leader);
    assert.equal(body.version, 1);
    assert.ok(body.raft_index > 0);
  });

  it('increments the version on each subsequent write', async () => {
    const leader = await cluster.leaderId();
    const second = await cluster.request<WriteBody>(leader, 'PUT', '/config/service/timeout', { value: '45s' });
    assert.equal(second.body.version, 2);
  });

  it('forwards a write sent to a follower to the current leader', async () => {
    const leader = await cluster.leaderId();
    const follower = await followerOf(leader);
    const response = await fetch(`${cluster.member(follower).apiUrl}/config/forwarded`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ value: 'via-follower' }),
    });
    assert.equal(response.status, 200);
    assert.equal(response.headers.get('x-config-forwarded-to'), leader);
    const body = (await response.json()) as WriteBody;
    assert.equal(body.success, true);
    assert.equal(body.leader, leader);
  });

  it('supports hierarchical keys', async () => {
    const leader = await cluster.leaderId();
    const { status } = await cluster.request<WriteBody>(leader, 'PUT', '/config/a/b/c/d', { value: 'deep' });
    assert.equal(status, 200);
    const read = await cluster.request<ReadBody>(leader, 'GET', '/config/a/b/c/d');
    assert.equal(read.body.value, 'deep');
  });

  it('rejects a malformed body with 400', async () => {
    const leader = await cluster.leaderId();
    const missing = await cluster.request<{ code: string }>(leader, 'PUT', '/config/bad', {});
    assert.equal(missing.status, 400);
    assert.equal(missing.body.code, 'INVALID_ARGUMENT');

    const wrongType = await cluster.request<{ code: string }>(leader, 'PUT', '/config/bad', { value: 42 });
    assert.equal(wrongType.status, 400);
  });

  it('rejects an invalid key with 400', async () => {
    const leader = await cluster.leaderId();
    const { status } = await cluster.request(leader, 'PUT', '/config/-bad-key', { value: 'x' });
    assert.equal(status, 400);
  });
});

describe('GET /config/{key}', () => {
  it('serves a linearizable read from any node', async () => {
    const leader = await cluster.leaderId();
    await cluster.request(leader, 'PUT', '/config/read/test', { value: 'v1' });

    for (const id of cluster.ids) {
      const { status, body } = await cluster.request<ReadBody>(id, 'GET', '/config/read/test');
      assert.equal(status, 200, `node ${id} served the read`);
      assert.equal(body.value, 'v1');
      assert.equal(body.consistency, 'linearizable');
      assert.ok(body.read_index > 0);
    }
  });

  it('serves a stale read locally from a follower', async () => {
    const leader = await cluster.leaderId();
    const follower = await followerOf(leader);
    await cluster.request(leader, 'PUT', '/config/stale/test', { value: 'v1' });
    await waitFor(() => cluster.member(follower).store.get('stale/test')?.value === 'v1', {
      description: 'the follower to apply the write',
    });

    const { status, body } = await cluster.request<ReadBody>(follower, 'GET', '/config/stale/test?consistency=stale');
    assert.equal(status, 200);
    assert.equal(body.consistency, 'stale');
    assert.equal(body.node, follower, 'a stale read is answered by the node that received it');
  });

  it('read-your-writes holds for a write immediately followed by a read', async () => {
    const leader = await cluster.leaderId();
    for (let i = 0; i < 15; i++) {
      await cluster.request(leader, 'PUT', '/config/ryw', { value: `v${i}` });
      const read = await cluster.request<ReadBody>(leader, 'GET', '/config/ryw');
      assert.equal(read.body.value, `v${i}`, `iteration ${i} observed its own write`);
    }
  });

  it('returns 404 for a missing key', async () => {
    const leader = await cluster.leaderId();
    const { status, body } = await cluster.request<{ code: string }>(leader, 'GET', '/config/does/not/exist');
    assert.equal(status, 404);
    assert.equal(body.code, 'NOT_FOUND');
  });

  it('rejects an unknown consistency level instead of downgrading silently', async () => {
    const leader = await cluster.leaderId();
    const { status } = await cluster.request(leader, 'GET', '/config/read/test?consistency=whatever');
    assert.equal(status, 400);
  });

  it('lists keys with an optional prefix', async () => {
    const leader = await cluster.leaderId();
    await cluster.request(leader, 'PUT', '/config/list/a', { value: '1' });
    await cluster.request(leader, 'PUT', '/config/list/b', { value: '2' });
    const { status, body } = await cluster.request<{ count: number; keys: Array<{ key: string }> }>(
      leader,
      'GET',
      '/config?prefix=list/',
    );
    assert.equal(status, 200);
    assert.equal(body.count, 2);
    assert.deepEqual(
      body.keys.map((k) => k.key),
      ['list/a', 'list/b'],
    );
  });
});

describe('DELETE /config/{key}', () => {
  it('deletes an existing key and reports 404 on a second attempt', async () => {
    const leader = await cluster.leaderId();
    await cluster.request(leader, 'PUT', '/config/to/delete', { value: 'x' });
    const first = await cluster.request<{ deleted: boolean }>(leader, 'DELETE', '/config/to/delete');
    assert.equal(first.status, 200);
    assert.equal(first.body.deleted, true);

    const second = await cluster.request<{ deleted: boolean }>(leader, 'DELETE', '/config/to/delete');
    assert.equal(second.status, 404);
    assert.equal(second.body.deleted, false);

    const read = await cluster.request(leader, 'GET', '/config/to/delete');
    assert.equal(read.status, 404);
  });
});

describe('routing errors', () => {
  it('returns 404 for an unknown path and 405 for a wrong method', async () => {
    const leader = await cluster.leaderId();
    assert.equal((await cluster.request(leader, 'GET', '/nope')).status, 404);
    assert.equal((await cluster.request(leader, 'DELETE', '/status')).status, 405);
  });
});

describe('admin endpoints', () => {
  it('reports replication progress for every follower', async () => {
    const leader = await cluster.leaderId();
    const { status, body } = await cluster.request<{
      role: string;
      followers: Array<{ id: string; match_index: number; lag_entries: number; reachable: boolean }>;
    }>(leader, 'GET', '/admin/replication-status');
    assert.equal(status, 200);
    assert.equal(body.role, 'leader');
    assert.equal(body.followers.length, 2);
    for (const follower of body.followers) {
      assert.equal(follower.reachable, true, `${follower.id} is reachable`);
      assert.ok(follower.match_index > 0, `${follower.id} has replicated entries`);
      assert.ok(follower.lag_entries <= 1, `${follower.id} lag is ${follower.lag_entries}`);
    }
  });

  it('snapshots the cluster state into a restorable document', async () => {
    const leader = await cluster.leaderId();
    await cluster.request(leader, 'PUT', '/config/snap/key', { value: 'snapshot-me' });
    const { status, body } = await cluster.request<{
      lastIncludedIndex: number;
      state: { records: Array<{ key: string; value: string }> };
    }>(leader, 'POST', '/admin/snapshot');
    assert.equal(status, 200);
    assert.ok(body.lastIncludedIndex > 0);
    assert.ok(body.state.records.some((r) => r.key === 'snap/key' && r.value === 'snapshot-me'));
  });

  it('exposes the raw log for consistency auditing', async () => {
    const leader = await cluster.leaderId();
    const { status, body } = await cluster.request<{ snapshotIndex: number; entries: unknown[] }>(
      leader,
      'GET',
      '/admin/log?limit=5',
    );
    assert.equal(status, 200);
    assert.ok(Array.isArray(body.entries));
  });
});

describe('POST /election/trigger', () => {
  it('moves leadership to another node and keeps data intact', async () => {
    const before = await cluster.leaderId();
    await cluster.request(before, 'PUT', '/config/election/probe', { value: 'kept' });

    const { status, body } = await cluster.request<{ new_leader: string; previous_leader: string }>(
      before,
      'POST',
      '/election/trigger',
    );
    assert.equal(status, 200);
    assert.notEqual(body.new_leader, before, 'leadership actually moved');

    const after = await cluster.leaderId();
    assert.equal(after, body.new_leader);

    const read = await cluster.request<ReadBody>(after, 'GET', '/config/election/probe');
    assert.equal(read.body.value, 'kept', 'no data was lost across the handover');
  });

  it('a follower can campaign and win on request', async () => {
    const leader = await cluster.leaderId();
    const follower = await followerOf(leader);
    const { status, body } = await cluster.request<{ new_leader: string }>(follower, 'POST', '/election/trigger');
    assert.equal(status, 200);
    assert.equal(body.new_leader, follower);
    assert.equal(await cluster.leaderId(), follower);
  });
});

describe('chaos endpoints', () => {
  it('injects and heals a consensus-path partition', async () => {
    const leader = await cluster.leaderId();
    const others = cluster.ids.filter((id) => id !== leader);

    // Isolate the leader from both followers on the Raft port only. Its client
    // port stays reachable, which is what makes the stale-read check meaningful.
    const injected = await cluster.request<{ blockedOutbound: string[] }>(leader, 'POST', '/chaos/partition', {
      peers: others,
      direction: 'both',
    });
    assert.equal(injected.status, 200);
    assert.deepEqual([...injected.body.blockedOutbound].sort(), [...others].sort());

    // A linearizable write on the isolated leader must fail, not silently win.
    const write = await cluster.request<{ code: string }>(leader, 'PUT', '/config/partitioned', { value: 'nope' });
    assert.ok(write.status >= 421, `expected a failure status, got ${write.status}`);

    // The majority elects a fresh leader and accepts writes.
    await waitFor(
      () => others.some((id) => cluster.member(id).raft.isLeader()),
      { timeoutMs: 8000, description: 'the majority side to elect a new leader' },
    );
    const newLeader = others.find((id) => cluster.member(id).raft.isLeader()) as string;
    const majorityWrite = await cluster.request<WriteBody>(newLeader, 'PUT', '/config/majority', { value: 'committed' });
    assert.equal(majorityWrite.status, 200);

    // The isolated node can still answer a stale read, clearly labelled.
    const stale = await cluster.request<ReadBody>(leader, 'GET', '/config/election/probe?consistency=stale');
    assert.equal(stale.status, 200);
    assert.equal(stale.body.consistency, 'stale');

    await cluster.request(leader, 'POST', '/chaos/reset');
    await waitFor(
      () => {
        const digests = new Set(cluster.live().map((m) => m.store.digest()));
        return digests.size === 1;
      },
      { timeoutMs: 10000, description: 'the cluster to reconverge after healing' },
    );
    const converged = await cluster.leaderId();
    const read = await cluster.request<ReadBody>(converged, 'GET', '/config/majority');
    assert.equal(read.body.value, 'committed');
    assert.equal((await cluster.request(converged, 'GET', '/config/partitioned')).status, 404, 'the failed write never landed');
  });
});

describe('failure detection', () => {
  it('marks a stopped node unreachable and opens its circuit breaker', async () => {
    const leader = await cluster.leaderId();
    const victim = await followerOf(leader);
    await cluster.kill(victim);

    await waitFor(
      async () => {
        const { body } = await cluster.request<StatusBody>(leader, 'GET', '/status');
        const peer = body.peers.find((p) => p.id === victim);
        return peer?.reachable === false;
      },
      { timeoutMs: 5000, description: `the failure detector to mark ${victim} down` },
    );

    await waitFor(
      async () => {
        const { body } = await cluster.request<StatusBody>(leader, 'GET', '/status');
        return body.circuit_breakers[victim]?.state !== 'closed';
      },
      { timeoutMs: 5000, description: `the circuit breaker for ${victim} to open` },
    );

    // The remaining majority is still fully writable and readable.
    const write = await cluster.request<WriteBody>(leader, 'PUT', '/config/after/failure', { value: 'still-works' });
    assert.equal(write.status, 200);
    const read = await cluster.request<ReadBody>(leader, 'GET', '/config/after/failure');
    assert.equal(read.body.value, 'still-works');

    // And it reports itself as degraded-but-healthy: quorum is intact.
    const { body } = await cluster.request<StatusBody>(leader, 'GET', '/status');
    assert.equal(body.healthy, true, 'quorum is intact with 2 of 3 nodes');
    await sleep(50);
  });
});
