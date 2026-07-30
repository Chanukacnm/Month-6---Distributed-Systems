/**
 * Public REST API.
 *
 * Cross-cutting behaviour applied to every request, in order:
 *   1. concurrency bulkhead  - shed with 503 above server.maxConcurrentRequests
 *   2. hard request deadline - never let a client socket hang past the budget
 *   3. leader routing        - writes and linearizable reads are transparently
 *                              forwarded to the current leader, once
 *   4. metrics + structured access log, labelled by route template
 *
 * Leader forwarding is what makes a dumb round-robin load balancer correct: any
 * node accepts any request. The `X-Config-Proxied` header breaks forwarding
 * loops, so a stale leader hint degrades to a 421 rather than an infinite bounce.
 */

import http from 'node:http';
import v8 from 'node:v8';
import type { NodeConfig } from '../config/index.ts';
import type { RaftNode } from '../consensus/raft.ts';
import { LeadershipLostError, NoQuorumError, NotLeaderError, TimeoutError } from '../consensus/types.ts';
import type { Logger } from '../observability/logger.ts';
import type { Metrics } from '../observability/metrics.ts';
import type { FaultInjector } from '../replication/faults.ts';
import type { HttpRaftTransport } from '../replication/transport.ts';
import type { DegradationMonitor } from '../resilience/degradation.ts';
import type { KeyValueStore } from '../storage/kv.ts';
import type { SnapshotRecord } from '../storage/persistence.ts';
import { HttpError, sendJson, sendText } from '../util/http.ts';
import { Router, type RouteContext } from './router.ts';
import { ConfigService, ValidationError, parseConsistency } from './service.ts';

export type ApiDeps = {
  config: NodeConfig;
  raft: RaftNode;
  service: ConfigService;
  store: KeyValueStore;
  metrics: Metrics;
  logger: Logger;
  transport: HttpRaftTransport;
  faults: FaultInjector;
  degradation: DegradationMonitor;
  startedAt: number;
};

const PROXY_HEADER = 'x-config-proxied';
const REQUEST_ID_HEADER = 'x-request-id';

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

// ===========================================================================
// Error mapping
// ===========================================================================

type ErrorShape = { status: number; body: Record<string, unknown>; headers?: Record<string, string> };

function mapError(err: unknown, nodeId: string): ErrorShape {
  if (err instanceof NotLeaderError) {
    // Two genuinely different situations, and load balancers must treat them
    // differently:
    //   leader known  -> 421 Misdirected Request. The client (or the node that
    //                    forwarded here) aimed at the wrong member; the hint
    //                    tells it where to go. Retrying blindly would loop.
    //   leader unknown -> 503 Service Unavailable + Retry-After. An election is
    //                    in progress; another member may already know better,
    //                    so this is safe and useful for an LB to retry.
    if (err.leaderId === null) {
      return {
        status: 503,
        body: { success: false, error: err.message, code: 'NO_LEADER', node: nodeId },
        headers: { 'retry-after': '1' },
      };
    }
    return {
      status: 421,
      body: { success: false, error: err.message, code: err.code, leader: err.leaderId, node: nodeId },
      headers: { 'x-config-leader': err.leaderId },
    };
  }
  if (err instanceof NoQuorumError) {
    return { status: 503, body: { success: false, error: err.message, code: err.code, node: nodeId }, headers: { 'retry-after': '1' } };
  }
  if (err instanceof LeadershipLostError) {
    return { status: 503, body: { success: false, error: err.message, code: err.code, node: nodeId }, headers: { 'retry-after': '1' } };
  }
  if (err instanceof TimeoutError) {
    return { status: 504, body: { success: false, error: err.message, code: err.code, node: nodeId } };
  }
  if (err instanceof ValidationError) {
    return { status: 400, body: { success: false, error: err.message, code: err.code, node: nodeId } };
  }
  if (err instanceof HttpError) {
    return { status: err.status || 500, body: { success: false, error: err.message, code: 'BAD_REQUEST', node: nodeId } };
  }
  return { status: 500, body: { success: false, error: (err as Error).message ?? 'internal error', code: 'INTERNAL', node: nodeId } };
}

// ===========================================================================
// Leader forwarding
// ===========================================================================

/**
 * Maps node ids to their client API address for leader forwarding.
 *
 * Uses `cluster.apiPeers` when configured. The fallback derives the host from
 * the Raft peer address and reuses this node's own client port, which is only
 * correct when every member publishes the same port - true under
 * docker-compose, false when several members share a host. Getting this wrong
 * makes a node forward to itself, so the explicit form is validated at boot.
 */
function buildApiAddresses(config: NodeConfig): Map<string, { host: string; port: number }> {
  const map = new Map<string, { host: string; port: number }>();
  const explicit = new Map((config.cluster.apiPeers ?? []).map((p) => [p.id, p.address]));
  for (const peer of config.cluster.peers) {
    const address = explicit.get(peer.id);
    if (address) {
      const [host, port] = address.split(':');
      map.set(peer.id, { host: host as string, port: Number(port) });
      continue;
    }
    map.set(peer.id, { host: peer.address.split(':')[0] as string, port: config.server.apiPort });
  }
  return map;
}

/**
 * Forwards the request to the leader.
 *
 * Resolves `true` once a response has been written, and `false` if the leader
 * could not be reached - deliberately *without* writing anything in that case,
 * so the caller can wait for a new leader and try again. Returning 503 on the
 * first failed forward is what turned a leader crash into a handful of client
 * errors: every follower still believed in the dead leader for about a second.
 */
function attemptProxy(ctx: RouteContext, target: { host: string; port: number }, deps: ApiDeps, leaderId: string): Promise<boolean> {
  const { logger, config } = deps;
  return new Promise<boolean>((resolve) => {
    const upstream = http.request(
      {
        host: target.host,
        port: target.port,
        method: ctx.req.method,
        path: `${ctx.pathname}${ctx.query.toString() ? `?${ctx.query.toString()}` : ''}`,
        timeout: config.server.requestTimeoutMs,
        headers: {
          'content-type': 'application/json',
          [PROXY_HEADER]: deps.raft.nodeId,
          ...(ctx.raw ? { 'content-length': String(ctx.raw.byteLength) } : {}),
          ...(ctx.req.headers[REQUEST_ID_HEADER] ? { [REQUEST_ID_HEADER]: String(ctx.req.headers[REQUEST_ID_HEADER]) } : {}),
        },
      },
      (upstreamRes) => {
        const chunks: Buffer[] = [];
        upstreamRes.on('data', (chunk: Buffer) => chunks.push(chunk));
        upstreamRes.on('end', () => {
          const payload = Buffer.concat(chunks);
          if (!ctx.res.headersSent) {
            ctx.res.writeHead(upstreamRes.statusCode ?? 502, {
              'content-type': upstreamRes.headers['content-type'] ?? 'application/json',
              'content-length': String(payload.byteLength),
              'x-config-forwarded-to': leaderId,
            });
          }
          ctx.res.end(payload);
          resolve(true);
        });
      },
    );
    const fail = (err: Error): void => {
      logger.warn('leader forwarding failed', { leader: leaderId, err: err.message });
      // No response written: the caller decides whether to wait for a new
      // leader and retry, or give up.
      if (ctx.res.headersSent) ctx.res.end();
      resolve(false);
    };
    upstream.on('timeout', () => upstream.destroy(new Error('leader forwarding timed out')));
    upstream.on('error', fail);
    if (ctx.raw) upstream.write(ctx.raw);
    upstream.end();
  });
}

/**
 * Ensures the request is handled by the leader. Returns true when the caller
 * should stop (the request was forwarded or rejected).
 *
 * When no leader is known the request is *parked* for a bounded period rather
 * than immediately rejected. An election completes in about a second, and the
 * client's budget is three, so waiting turns what would be a burst of 503s into
 * slightly slow successes. That matters for more than politeness: a load
 * balancer cannot distinguish "this backend is broken" from "this backend
 * correctly reported that an election is in progress", so an election-time 503
 * storm is what makes passive health checking dangerous (measured: a 223ms
 * election ejected all three backends and produced 64 HTTP 502s).
 */
async function routeToLeader(ctx: RouteContext, deps: ApiDeps, apiAddresses: Map<string, { host: string; port: number }>): Promise<boolean> {
  if (deps.raft.isLeader()) return false;

  const alreadyProxied = ctx.req.headers[PROXY_HEADER] !== undefined;
  let leaderId = deps.raft.currentLeader();

  if (leaderId === null && !alreadyProxied) {
    // Bounded at half the request budget so a parked request still leaves room
    // for the forwarded call to complete within the client's deadline.
    const budgetMs = Math.min(deps.config.raft.electionTimeoutMaxMs * 2, Math.floor(deps.config.server.requestTimeoutMs / 2));
    leaderId = await waitForLeader(deps.raft, budgetMs);
    // We may have won the election ourselves while parked.
    if (deps.raft.isLeader()) return false;
  }

  const reject = (hint: string | null): true => {
    const shape = mapError(new NotLeaderError(hint), deps.raft.nodeId);
    sendJson(ctx.res, shape.status, shape.body, shape.headers);
    return true;
  };

  if (leaderId === null || leaderId === deps.raft.nodeId || alreadyProxied) return reject(leaderId);

  const target = apiAddresses.get(leaderId);
  if (!target) return reject(leaderId);

  if (await attemptProxy(ctx, target, deps, leaderId)) return true;

  // The leader we knew about is gone. Wait for its replacement and try once
  // more, rather than handing the client an error it would only have to retry.
  const budgetMs = Math.min(deps.config.raft.electionTimeoutMaxMs * 2, Math.floor(deps.config.server.requestTimeoutMs / 2));
  const replacement = await waitForLeader(deps.raft, budgetMs, leaderId);
  if (deps.raft.isLeader()) return false;
  if (replacement === null || replacement === leaderId) return reject(replacement);

  const retryTarget = apiAddresses.get(replacement);
  if (!retryTarget) return reject(replacement);
  deps.logger.info('retrying forward against the new leader', { previous: leaderId, leader: replacement });
  if (await attemptProxy(ctx, retryTarget, deps, replacement)) return true;
  return reject(replacement);
}

// ===========================================================================
// Status payload
// ===========================================================================

function statusPayload(deps: ApiDeps): Record<string, unknown> {
  const status = deps.raft.status();
  const degradation = deps.degradation.snapshot();
  const healthy =
    status.leaderId !== null &&
    status.quorumAvailable &&
    degradation.level !== 'critical' &&
    status.role !== 'candidate';

  return {
    // --- fields required by the API specification -------------------------
    leader: status.leaderId,
    nodes: status.members,
    healthy,
    // --- operational detail ----------------------------------------------
    node: status.nodeId,
    role: status.role,
    term: status.term,
    voted_for: status.votedFor,
    commit_index: status.commitIndex,
    last_applied: status.lastApplied,
    last_log_index: status.lastLogIndex,
    last_log_term: status.lastLogTerm,
    persisted_index: status.persistedIndex,
    snapshot_index: status.snapshotIndex,
    quorum_size: status.quorumSize,
    healthy_members: status.healthyMembers,
    quorum_available: status.quorumAvailable,
    transferring: status.transferring,
    leader_since: status.leaderSince,
    last_leader_contact_ms_ago: status.lastLeaderContactMsAgo,
    leader_changes: status.leaderChanges,
    elections_started: status.electionsStarted,
    peers: status.peers.map((peer) => ({
      id: peer.id,
      next_index: peer.nextIndex,
      match_index: peer.matchIndex,
      lag_entries: peer.lagEntries,
      last_contact_ms_ago: peer.lastContactMsAgo,
      reachable: peer.reachable,
    })),
    state: deps.service.digest(),
    degradation,
    circuit_breakers: deps.transport.breakerStats(),
    chaos: deps.config.chaos.enabled ? deps.faults.state() : { enabled: false },
    uptime_seconds: Math.round((Date.now() - deps.startedAt) / 1000),
  };
}

async function waitForLeader(raft: RaftNode, timeoutMs: number, exclude?: string | null): Promise<string | null> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const leader = raft.currentLeader();
    if (leader !== null && (!exclude || leader !== exclude)) return leader;
    if (raft.isLeader()) return raft.nodeId;
    await sleep(10);
  }
  return raft.currentLeader();
}

// ===========================================================================
// Routes
// ===========================================================================

function registerConfigRoutes(router: Router, deps: ApiDeps, apiAddresses: Map<string, { host: string; port: number }>): void {
  const { service, raft, degradation, config } = deps;

  /**
   * Rejects a write when this node would be the one to execute it and is under
   * memory pressure.
   *
   * The order matters and this was wrong at first. Shedding *before* leader
   * routing meant a degraded follower refused writes it would only have
   * forwarded - and forwarding is nearly free, while executing the write costs a
   * log entry, a durable append and a pending promise. With two of three nodes
   * transiently degraded, chaos experiment 5 measured 33% of writes failing with
   * 503 DEGRADED even though a perfectly healthy leader was available. Shedding
   * after routing means only the node that would pay the cost declines.
   */
  const shedWriteIfDegraded = (ctx: Parameters<Parameters<Router['put']>[1]>[0]): boolean => {
    if (degradation.writesAllowed()) return false;
    sendJson(
      ctx.res,
      503,
      {
        success: false,
        error: 'node is shedding writes due to memory pressure',
        code: 'DEGRADED',
        node: raft.nodeId,
        degradation: degradation.snapshot(),
      },
      { 'retry-after': '2' },
    );
    return true;
  };

  router.put('/config/*key', async (ctx) => {
    if (await routeToLeader(ctx, deps, apiAddresses)) return;
    if (shedWriteIfDegraded(ctx)) return;

    const body = ctx.json<{ value?: unknown }>();
    if (!body || typeof body !== 'object') throw new ValidationError('body must be {"value": "<string>"}');
    const requestId = (ctx.req.headers[REQUEST_ID_HEADER] as string | undefined) ?? undefined;
    const outcome = await service.set(ctx.params.key as string, body.value, requestId);
    sendJson(ctx.res, 200, {
      success: true,
      leader: raft.nodeId,
      key: outcome.key,
      value: outcome.value,
      version: outcome.version,
      raft_index: outcome.raftIndex,
      term: outcome.term,
    });
  });

  router.delete('/config/*key', async (ctx) => {
    if (await routeToLeader(ctx, deps, apiAddresses)) return;
    if (shedWriteIfDegraded(ctx)) return;
    const requestId = (ctx.req.headers[REQUEST_ID_HEADER] as string | undefined) ?? undefined;
    const outcome = await service.delete(ctx.params.key as string, requestId);
    sendJson(ctx.res, outcome.deleted ? 200 : 404, {
      success: outcome.deleted,
      leader: raft.nodeId,
      key: ctx.params.key,
      deleted: outcome.deleted,
      raft_index: outcome.raftIndex,
    });
  });

  router.get('/config/*key', async (ctx) => {
    const consistency = parseConsistency(ctx.query.get('consistency'));
    // Linearizable reads must be served by the leader (ReadIndex); stale reads
    // are answered locally by any node, including one in a minority partition.
    if (consistency === 'linearizable' && (await routeToLeader(ctx, deps, apiAddresses))) return;

    const outcome = await service.get(ctx.params.key as string, consistency);
    if (!outcome.record) {
      sendJson(ctx.res, 404, {
        error: 'key not found',
        code: 'NOT_FOUND',
        key: ctx.params.key,
        node: raft.nodeId,
        consistency: outcome.consistency,
      });
      return;
    }
    sendJson(ctx.res, 200, {
      value: outcome.record.value,
      version: outcome.record.version,
      key: outcome.record.key,
      raft_index: outcome.record.raftIndex,
      updated_at: outcome.record.updatedAt,
      consistency: outcome.consistency,
      read_index: outcome.readIndex,
      node: raft.nodeId,
    });
  });

  router.get('/config', async (ctx) => {
    if (!degradation.scansAllowed()) {
      sendJson(ctx.res, 503, { error: 'scans disabled under critical memory pressure', code: 'DEGRADED', node: raft.nodeId }, { 'retry-after': '2' });
      return;
    }
    const consistency = parseConsistency(ctx.query.get('consistency'));
    if (consistency === 'linearizable' && (await routeToLeader(ctx, deps, apiAddresses))) return;
    const prefix = ctx.query.get('prefix') ?? undefined;
    const outcome = await service.list(prefix, consistency);
    sendJson(ctx.res, 200, {
      keys: outcome.records.map((r) => ({ key: r.key, value: r.value, version: r.version, raft_index: r.raftIndex })),
      count: outcome.records.length,
      consistency: outcome.consistency,
      read_index: outcome.readIndex,
      node: raft.nodeId,
    });
  });

  router.post('/election/trigger', async (ctx) => {
    const previous = raft.currentLeader();
    await raft.forceElection();
    const newLeader = await waitForLeader(raft, config.raft.electionTimeoutMaxMs * 3, previous === raft.nodeId ? previous : null);
    sendJson(ctx.res, newLeader ? 200 : 503, {
      new_leader: newLeader,
      previous_leader: previous,
      term: raft.status().term,
      node: raft.nodeId,
    });
  });
}

function registerAdminRoutes(router: Router, deps: ApiDeps): void {
  const { raft, config, store, logger } = deps;

  router.post('/admin/stepdown', async (ctx) => {
    const body = ctx.json<{ target?: string }>() ?? {};
    const previous = raft.nodeId;
    const target = await raft.transferLeadership({
      ...(body.target ? { target: body.target } : {}),
      timeoutMs: config.raft.electionTimeoutMaxMs * 2,
    });
    const newLeader = await waitForLeader(raft, config.raft.electionTimeoutMaxMs * 3, previous);
    sendJson(ctx.res, 200, { success: true, previous_leader: previous, transfer_target: target, new_leader: newLeader });
  });

  router.get('/admin/replication-status', (ctx) => {
    const status = raft.status();
    sendJson(ctx.res, 200, {
      node: status.nodeId,
      role: status.role,
      term: status.term,
      leader: status.leaderId,
      commit_index: status.commitIndex,
      last_applied: status.lastApplied,
      last_log_index: status.lastLogIndex,
      snapshot_index: status.snapshotIndex,
      followers: status.peers.map((peer) => ({
        id: peer.id,
        match_index: peer.matchIndex,
        next_index: peer.nextIndex,
        lag_entries: peer.lagEntries,
        last_contact_ms_ago: peer.lastContactMsAgo,
        reachable: peer.reachable,
      })),
      circuit_breakers: deps.transport.breakerStats(),
    });
  });

  router.post('/admin/snapshot', async (ctx) => {
    const record = await raft.takeSnapshot();
    sendJson(ctx.res, 200, record);
  });

  router.post('/admin/restore', async (ctx) => {
    const record = ctx.json<SnapshotRecord>();
    if (!record || typeof record.lastIncludedIndex !== 'number') {
      throw new ValidationError('body must be a snapshot document from POST /admin/snapshot');
    }
    await raft.restoreSnapshot(record);
    sendJson(ctx.res, 200, { success: true, last_included_index: record.lastIncludedIndex, keys: store.size() });
  });

  router.post('/admin/become-follower', (ctx) => {
    raft.becomeFollowerForOps('operator requested step down to follower');
    sendJson(ctx.res, 200, { success: true, node: raft.nodeId, role: raft.status().role });
  });

  router.post('/admin/resync', async (ctx) => {
    await raft.resync();
    logger.warn('operator triggered resync');
    sendJson(ctx.res, 200, { success: true, node: raft.nodeId, message: 'local state cleared, awaiting leader snapshot' });
  });

  router.get('/admin/log', (ctx) => {
    const limit = Number(ctx.query.get('limit') ?? '50');
    sendJson(ctx.res, 200, raft.logDump(Number.isFinite(limit) ? Math.min(1000, Math.max(1, limit)) : 50));
  });
}

function registerChaosRoutes(router: Router, deps: ApiDeps): void {
  const { faults, config, logger, raft } = deps;

  const guard = (ctx: RouteContext): boolean => {
    if (config.chaos.enabled) return false;
    sendJson(ctx.res, 403, { error: 'chaos endpoints are disabled', code: 'CHAOS_DISABLED', node: raft.nodeId });
    return true;
  };

  router.get('/chaos/state', (ctx) => {
    if (guard(ctx)) return;
    sendJson(ctx.res, 200, { enabled: true, ...faults.state() });
  });

  router.post('/chaos/partition', (ctx) => {
    if (guard(ctx)) return;
    const body = ctx.json<{ peers?: string[]; direction?: 'inbound' | 'outbound' | 'both' }>() ?? {};
    const peers = Array.isArray(body.peers) ? body.peers : [];
    if (peers.length === 0) throw new ValidationError('body must be {"peers": ["node-2"], "direction": "both"}');
    faults.partition({ peers, direction: body.direction ?? 'both' });
    logger.error('chaos: partition injected', { peers, direction: body.direction ?? 'both' });
    sendJson(ctx.res, 200, { success: true, ...faults.state() });
  });

  router.post('/chaos/heal', (ctx) => {
    if (guard(ctx)) return;
    const body = ctx.json<{ peers?: string[] }>() ?? {};
    faults.heal(body.peers);
    logger.warn('chaos: partition healed', { peers: body.peers ?? 'all' });
    sendJson(ctx.res, 200, { success: true, ...faults.state() });
  });

  router.post('/chaos/latency', (ctx) => {
    if (guard(ctx)) return;
    const body = ctx.json<{ ms?: number }>() ?? {};
    faults.setLatency(Number(body.ms ?? 0));
    logger.error('chaos: latency injected', { ms: body.ms });
    sendJson(ctx.res, 200, { success: true, ...faults.state() });
  });

  router.post('/chaos/drop', (ctx) => {
    if (guard(ctx)) return;
    const body = ctx.json<{ rate?: number }>() ?? {};
    faults.setDropRate(Number(body.rate ?? 0));
    logger.error('chaos: packet loss injected', { rate: body.rate });
    sendJson(ctx.res, 200, { success: true, ...faults.state() });
  });

  router.post('/chaos/freeze', (ctx) => {
    if (guard(ctx)) return;
    const body = ctx.json<{ frozen?: boolean }>() ?? {};
    faults.setFrozen(body.frozen !== false);
    logger.error('chaos: consensus path frozen', { frozen: body.frozen !== false });
    sendJson(ctx.res, 200, { success: true, ...faults.state() });
  });

  router.post('/chaos/reset', (ctx) => {
    if (guard(ctx)) return;
    faults.reset();
    logger.warn('chaos: all faults cleared');
    sendJson(ctx.res, 200, { success: true, ...faults.state() });
  });

  /**
   * Allocates and retains memory, to drive the degradation path deliberately.
   *
   * Getting this to actually grow the measured heap took two attempts, and both
   * failures are worth recording because they are easy to repeat:
   *
   *   - `Buffer.alloc` grows RSS and external memory but NOT `used_heap_size`,
   *     which is what the watchdog measures. The heap ratio never moved.
   *   - `'x'.repeat(1MB)` in a loop produces identical strings that V8 shares,
   *     so 100 allocations cost about one megabyte in total.
   *
   * Arrays of distinct integers cannot be shared or moved off-heap, and they
   * mirror the real consumers here: the key/value map and the uncompacted log.
   */
  router.post('/chaos/allocate', (ctx) => {
    if (guard(ctx)) return;
    const body = ctx.json<{ mb?: number; release?: boolean }>() ?? {};
    const report = (extra: Record<string, unknown> = {}): void => {
      const stats = v8.getHeapStatistics();
      sendJson(ctx.res, 200, {
        success: true,
        retained_mb: ballast.length,
        heap_used_mb: Math.round(stats.used_heap_size / 1024 / 1024),
        heap_limit_mb: Math.round(stats.heap_size_limit / 1024 / 1024),
        rss_mb: Math.round(process.memoryUsage().rss / 1024 / 1024),
        heap_ratio: Number(deps.degradation.heapRatio().toFixed(4)),
        ...extra,
      });
    };

    if (body.release) {
      ballast.length = 0;
      ballastSeed = 0;
      // Dropping the references is not enough: `used_heap_size` - what the
      // watchdog measures - only falls after a major GC, and with no allocation
      // pressure V8 may not run one for a long time. Without this the node stays
      // "degraded" long after the memory is free, which silently contaminated
      // every experiment that ran after the resource-exhaustion one.
      // Requires --expose-gc, which is set only in the chaos environment.
      globalThis.gc?.();
      report({ level: deps.degradation.sample(), gc_forced: typeof globalThis.gc === 'function' });
      return;
    }
    // Safety valve: the point of this endpoint is to reach the degradation
    // threshold, not to run V8 out of heap. Past 88% a further allocation is
    // likely to abort the process, which would destroy the very behaviour the
    // experiment is trying to observe.
    if (deps.degradation.heapRatio() >= 0.88) {
      report({ level: deps.degradation.sample(), refused: true, reason: 'heap ratio already above 0.88' });
      return;
    }
    const mb = Math.max(0, Math.min(4096, Number(body.mb ?? 0)));
    for (let i = 0; i < mb; i++) {
      const chunk = new Array<number>(BALLAST_CHUNK_SLOTS);
      for (let slot = 0; slot < BALLAST_CHUNK_SLOTS; slot++) chunk[slot] = ballastSeed++;
      ballast.push(chunk);
    }
    report({ level: deps.degradation.sample() });
  });
}

/** Retained heap allocations for the resource-exhaustion experiment. */
const ballast: number[][] = [];
let ballastSeed = 0;
/** ~1 MiB per chunk as a FixedArray of small integers. */
const BALLAST_CHUNK_SLOTS = 262_144;

function registerHealthRoutes(router: Router, deps: ApiDeps): void {
  const { raft, config, metrics, degradation } = deps;

  // Liveness: the process is up and the event loop is responsive. Deliberately
  // does NOT depend on quorum, so Docker/Kubernetes will not restart a healthy
  // node just because it is in a minority partition.
  router.get('/health', (ctx) => {
    const status = raft.status();
    sendJson(ctx.res, 200, {
      status: 'ok',
      node: status.nodeId,
      role: status.role,
      term: status.term,
      degradation: degradation.current(),
    });
  });

  // Readiness: this node can serve traffic. Fails while no leader is known so a
  // load balancer stops sending it requests during an election.
  router.get('/ready', (ctx) => {
    const status = raft.status();
    const staleContact =
      status.role !== 'leader' &&
      (status.lastLeaderContactMsAgo === null || status.lastLeaderContactMsAgo > config.raft.electionTimeoutMaxMs);
    const ready = status.leaderId !== null && !staleContact && degradation.current() !== 'critical';
    sendJson(ctx.res, ready ? 200 : 503, {
      ready,
      node: status.nodeId,
      role: status.role,
      leader: status.leaderId,
      last_leader_contact_ms_ago: status.lastLeaderContactMsAgo,
      degradation: degradation.current(),
    });
  });

  router.get('/status', (ctx) => sendJson(ctx.res, 200, statusPayload(deps)));

  router.get('/metrics', (ctx) => {
    if (!config.observability.metricsEnabled) {
      sendJson(ctx.res, 404, { error: 'metrics disabled' });
      return;
    }
    sendText(ctx.res, 200, metrics.registry.expose(), 'text/plain; version=0.0.4; charset=utf-8');
  });
}

export function buildRouter(deps: ApiDeps): Router {
  const router = new Router();
  const apiAddresses = buildApiAddresses(deps.config);
  registerHealthRoutes(router, deps);
  registerConfigRoutes(router, deps, apiAddresses);
  registerAdminRoutes(router, deps);
  registerChaosRoutes(router, deps);
  return router;
}

// ===========================================================================
// Server
// ===========================================================================

async function readRaw(req: http.IncomingMessage, maxBytes: number): Promise<Buffer | null> {
  if (req.method === 'GET' || req.method === 'HEAD') return null;
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    const buffer = chunk as Buffer;
    size += buffer.byteLength;
    if (size > maxBytes) throw new HttpError(413, 'request body too large');
    chunks.push(buffer);
  }
  return size === 0 ? null : Buffer.concat(chunks);
}

export function createApiServer(deps: ApiDeps): http.Server {
  const { config, metrics, logger, raft } = deps;
  const router = buildRouter(deps);
  const maxBody = 1024 * 1024;
  let inflight = 0;

  const server = http.createServer((req, res) => {
    const startedAt = process.hrtime.bigint();
    const url = new URL(req.url ?? '/', 'http://localhost');
    const pathname = url.pathname;
    const matched = router.match(req.method ?? 'GET', pathname);
    const routeLabel = matched?.route.template ?? (router.pathExists(pathname) ? 'method_not_allowed' : 'not_found');

    res.setHeader('x-config-node', raft.nodeId);

    res.on('finish', () => {
      const seconds = Number(process.hrtime.bigint() - startedAt) / 1e9;
      const labels = { node: raft.nodeId, method: req.method ?? 'GET', route: routeLabel };
      metrics.requestDuration.observe(seconds, labels);
      metrics.requests.inc({ ...labels, status: String(res.statusCode) });
      const level = res.statusCode >= 500 ? 'warn' : 'debug';
      logger[level]('http request', {
        method: req.method,
        path: pathname,
        route: routeLabel,
        status: res.statusCode,
        duration_ms: Number((seconds * 1000).toFixed(2)),
        proxied: req.headers[PROXY_HEADER] ?? undefined,
      });
    });

    void (async () => {
      // 1. Bulkhead: refuse work we cannot finish rather than queueing forever.
      if (inflight >= config.server.maxConcurrentRequests) {
        metrics.shedRequests.inc({ node: raft.nodeId });
        sendJson(res, 503, { error: 'server is shedding load', code: 'OVERLOADED', node: raft.nodeId }, { 'retry-after': '1' });
        return;
      }
      inflight++;
      metrics.inflight.set(inflight, { node: raft.nodeId });

      // 2. Hard deadline so no client socket can hang indefinitely.
      const deadline = setTimeout(() => {
        if (!res.headersSent) {
          sendJson(res, 504, { error: 'request exceeded server deadline', code: 'TIMEOUT', node: raft.nodeId });
        }
        res.end();
      }, config.server.requestTimeoutMs + 1000);
      if (typeof deadline.unref === 'function') deadline.unref();

      try {
        if (!matched) {
          const status = router.pathExists(pathname) ? 405 : 404;
          sendJson(res, status, { error: status === 405 ? 'method not allowed' : 'not found', path: pathname });
          return;
        }
        const raw = await readRaw(req, maxBody);
        const ctx: RouteContext = {
          req,
          res,
          params: matched.params,
          query: url.searchParams,
          pathname,
          route: matched.route.template,
          raw,
          json<T>(): T | undefined {
            if (!raw) return undefined;
            try {
              return JSON.parse(raw.toString('utf8')) as T;
            } catch {
              throw new HttpError(400, 'request body is not valid JSON');
            }
          },
        };
        await matched.route.handler(ctx);
        if (!res.headersSent) sendJson(res, 204, null);
      } catch (err) {
        const shape = mapError(err, raft.nodeId);
        if (shape.status >= 500) logger.error('request failed', { path: pathname, err });
        if (!res.headersSent) sendJson(res, shape.status, shape.body, shape.headers);
        else res.end();
      } finally {
        clearTimeout(deadline);
        inflight--;
        metrics.inflight.set(inflight, { node: raft.nodeId });
      }
    })();
  });

  server.keepAliveTimeout = config.server.keepAliveTimeoutMs;
  server.headersTimeout = config.server.keepAliveTimeoutMs + 1000;
  server.on('clientError', (_err, socket) => {
    if (socket.writable) socket.end('HTTP/1.1 400 Bad Request\r\n\r\n');
  });
  return server;
}
