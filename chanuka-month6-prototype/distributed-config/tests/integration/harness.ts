/**
 * Integration test harness.
 *
 * Two cluster flavours:
 *
 *   InProcessCluster - RaftNodes wired through an in-memory transport. Fast and
 *       fully deterministic in its failure injection (drop a link, kill a node,
 *       restart it against the same storage), so protocol-level properties can
 *       be asserted without port juggling.
 *
 *   HttpCluster - real HTTP servers on real ports with the durable file-backed
 *       storage engine, used to exercise the REST surface, leader forwarding and
 *       crash recovery end to end.
 */

import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Server } from 'node:http';

import { createApiServer, type ApiDeps } from '../../node/src/api/server.ts';
import { ConfigService } from '../../node/src/api/service.ts';
import { buildConfig, type NodeConfig } from '../../node/src/config/index.ts';
import { parseYaml } from '../../node/src/config/yaml.ts';
import { RaftNode, type RaftTiming } from '../../node/src/consensus/raft.ts';
import type {
  AppendEntriesRequest,
  AppendEntriesResponse,
  InstallSnapshotRequest,
  InstallSnapshotResponse,
  NodeId,
  RaftTransport,
  RequestVoteRequest,
  RequestVoteResponse,
  TimeoutNowRequest,
  TimeoutNowResponse,
} from '../../node/src/consensus/types.ts';
import { createLogger, nullLogger, type Logger } from '../../node/src/observability/logger.ts';
import { createMetrics, type Metrics } from '../../node/src/observability/metrics.ts';
import { FaultInjector } from '../../node/src/replication/faults.ts';
import { createPeerServer } from '../../node/src/replication/peer-server.ts';
import { HttpRaftTransport } from '../../node/src/replication/transport.ts';
import { DegradationMonitor } from '../../node/src/resilience/degradation.ts';
import { KeyValueStore } from '../../node/src/storage/kv.ts';
import { MemoryStorage, Storage } from '../../node/src/storage/persistence.ts';

export const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** Fast timings so a full election completes in a few hundred milliseconds. */
export const TEST_TIMING: RaftTiming = {
  heartbeatIntervalMs: 30,
  electionTimeoutMinMs: 150,
  electionTimeoutMaxMs: 300,
  rpcTimeoutMs: 80,
  failureDetectorTimeoutMs: 200,
  checkQuorumTimeoutMs: 300,
  preVote: true,
  maxEntriesPerAppend: 64,
  snapshotThresholdEntries: 1000,
};

export async function waitFor(
  predicate: () => boolean | Promise<boolean>,
  options: { timeoutMs?: number; intervalMs?: number; description?: string } = {},
): Promise<void> {
  const timeoutMs = options.timeoutMs ?? 5000;
  const intervalMs = options.intervalMs ?? 10;
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await sleep(intervalMs);
  }
  throw new Error(`timed out after ${timeoutMs}ms waiting for ${options.description ?? 'condition'}`);
}

// ===========================================================================
// In-process cluster
// ===========================================================================

export type InProcessMember = {
  id: NodeId;
  raft: RaftNode;
  store: KeyValueStore;
  storage: MemoryStorage;
  metrics: Metrics;
  running: boolean;
};

class InMemoryTransport implements RaftTransport {
  private readonly from: NodeId;
  private readonly cluster: InProcessCluster;

  constructor(from: NodeId, cluster: InProcessCluster) {
    this.from = from;
    this.cluster = cluster;
  }

  private async deliver<TRes>(to: NodeId, invoke: (target: RaftNode) => Promise<TRes>): Promise<TRes> {
    if (!this.cluster.linkUp(this.from, to)) {
      await sleep(TEST_TIMING.rpcTimeoutMs);
      throw new Error(`link ${this.from}->${to} is down`);
    }
    const target = this.cluster.rawMember(to);
    if (!target || !target.running) {
      await sleep(TEST_TIMING.rpcTimeoutMs);
      throw new Error(`node ${to} is down`);
    }
    // One event-loop turn of latency keeps ordering realistic.
    await sleep(1);
    if (!this.cluster.linkUp(this.from, to)) throw new Error(`link ${this.from}->${to} went down mid-flight`);
    return invoke(target.raft);
  }

  requestVote(peer: NodeId, req: RequestVoteRequest): Promise<RequestVoteResponse> {
    return this.deliver(peer, (raft) => raft.handleRequestVote(req));
  }

  appendEntries(peer: NodeId, req: AppendEntriesRequest): Promise<AppendEntriesResponse> {
    return this.deliver(peer, (raft) => raft.handleAppendEntries(req));
  }

  installSnapshot(peer: NodeId, req: InstallSnapshotRequest): Promise<InstallSnapshotResponse> {
    return this.deliver(peer, (raft) => raft.handleInstallSnapshot(req));
  }

  timeoutNow(peer: NodeId, req: TimeoutNowRequest): Promise<TimeoutNowResponse> {
    return this.deliver(peer, (raft) => raft.handleTimeoutNow(req));
  }
}

export type InProcessOptions = {
  size?: number;
  timing?: Partial<RaftTiming>;
  logger?: Logger;
};

export class InProcessCluster {
  readonly members = new Map<NodeId, InProcessMember>();
  readonly ids: NodeId[];
  private readonly brokenLinks = new Set<string>();
  private readonly timing: RaftTiming;
  private readonly logger: Logger;

  private constructor(ids: NodeId[], timing: RaftTiming, logger: Logger) {
    this.ids = ids;
    this.timing = timing;
    this.logger = logger;
  }

  static async create(options: InProcessOptions = {}): Promise<InProcessCluster> {
    const size = options.size ?? 3;
    const ids = Array.from({ length: size }, (_, i) => `node-${i + 1}`);
    const timing = { ...TEST_TIMING, ...options.timing };
    const cluster = new InProcessCluster(ids, timing, options.logger ?? nullLogger);
    for (const id of ids) cluster.build(id, new MemoryStorage(), new KeyValueStore());
    await Promise.all([...cluster.members.values()].map((m) => m.raft.start()));
    return cluster;
  }

  private build(id: NodeId, storage: MemoryStorage, store: KeyValueStore): InProcessMember {
    const metrics = createMetrics(id);
    const raft = new RaftNode({
      nodeId: id,
      members: this.ids,
      transport: new InMemoryTransport(id, this),
      storage,
      stateMachine: store,
      metrics,
      logger: this.logger,
      timing: this.timing,
    });
    const member: InProcessMember = { id, raft, store, storage, metrics, running: true };
    this.members.set(id, member);
    return member;
  }

  rawMember(id: NodeId): InProcessMember | undefined {
    return this.members.get(id);
  }

  member(id: NodeId): InProcessMember {
    const member = this.members.get(id);
    if (!member) throw new Error(`unknown member ${id}`);
    return member;
  }

  linkUp(from: NodeId, to: NodeId): boolean {
    return !this.brokenLinks.has(`${from}->${to}`);
  }

  /** Breaks both directions between every pair spanning the two groups. */
  partition(groupA: NodeId[], groupB: NodeId[]): void {
    for (const a of groupA) {
      for (const b of groupB) {
        this.brokenLinks.add(`${a}->${b}`);
        this.brokenLinks.add(`${b}->${a}`);
      }
    }
  }

  /** Breaks a single direction, producing an asymmetric partition. */
  breakLink(from: NodeId, to: NodeId): void {
    this.brokenLinks.add(`${from}->${to}`);
  }

  heal(): void {
    this.brokenLinks.clear();
  }

  leaders(): InProcessMember[] {
    return [...this.members.values()].filter((m) => m.running && m.raft.status().role === 'leader');
  }

  async waitForLeader(timeoutMs = 5000): Promise<InProcessMember> {
    await waitFor(() => this.leaders().length === 1, { timeoutMs, description: 'exactly one leader' });
    return this.leaders()[0] as InProcessMember;
  }

  async waitForLeaderOtherThan(excluded: NodeId, timeoutMs = 5000): Promise<InProcessMember> {
    await waitFor(
      () => {
        const leaders = this.leaders();
        return leaders.length === 1 && (leaders[0] as InProcessMember).id !== excluded;
      },
      { timeoutMs, description: `a leader other than ${excluded}` },
    );
    return this.leaders()[0] as InProcessMember;
  }

  /** Simulates a hard crash: timers stop, storage survives. */
  async kill(id: NodeId): Promise<void> {
    const member = this.member(id);
    member.running = false;
    await member.raft.stop();
  }

  /** Restarts a killed node against the storage it left behind. */
  async restart(id: NodeId): Promise<InProcessMember> {
    const previous = this.member(id);
    const member = this.build(id, previous.storage, new KeyValueStore());
    await member.raft.start();
    return member;
  }

  async stop(): Promise<void> {
    for (const member of this.members.values()) {
      if (member.running) {
        member.running = false;
        await member.raft.stop();
      }
    }
  }

  /** State-machine digests of every live node; equal digests == consistent. */
  digests(): Map<NodeId, string> {
    const out = new Map<NodeId, string>();
    for (const member of this.members.values()) {
      if (member.running) out.set(member.id, member.store.digest());
    }
    return out;
  }

  async waitForConvergence(timeoutMs = 5000): Promise<string> {
    await waitFor(
      () => {
        const values = [...this.digests().values()];
        return values.length > 0 && values.every((d) => d === values[0]);
      },
      { timeoutMs, description: 'all live nodes to converge on the same digest' },
    );
    return [...this.digests().values()][0] as string;
  }
}

// ===========================================================================
// HTTP cluster
// ===========================================================================

export type HttpMember = {
  id: NodeId;
  config: NodeConfig;
  raft: RaftNode;
  store: KeyValueStore;
  storage: Storage;
  metrics: Metrics;
  faults: FaultInjector;
  degradation: DegradationMonitor;
  apiServer: Server;
  peerServer: Server;
  apiUrl: string;
  running: boolean;
};

const CONFIG_TEMPLATE = `
node:
  id: NODE_ID
  advertise: NODE_ADVERTISE
cluster:
  peers: CLUSTER_PEERS
  apiPeers: CLUSTER_API_PEERS
server:
  apiPort: API_PORT
  peerPort: PEER_PORT
  keepAliveTimeoutMs: 2000
  requestTimeoutMs: 2000
  maxConcurrentRequests: 128
raft:
  heartbeatIntervalMs: 50
  electionTimeoutMinMs: 250
  electionTimeoutMaxMs: 500
  rpcTimeoutMs: 150
  failureDetectorTimeoutMs: 300
  checkQuorumTimeoutMs: 500
  preVote: true
  maxEntriesPerAppend: 64
  snapshotThresholdEntries: 1000
  fsync: false
storage:
  dataDir: DATA_DIR
resilience:
  circuitBreaker:
    enabled: true
    failureThreshold: 3
    openMs: 200
    halfOpenSuccesses: 1
chaos:
  enabled: true
observability:
  logLevel: error
  metricsEnabled: true
`;

export class HttpCluster {
  readonly members = new Map<NodeId, HttpMember>();
  readonly ids: NodeId[];
  private readonly dataRoot: string;
  private readonly basePort: number;

  private constructor(ids: NodeId[], dataRoot: string, basePort: number) {
    this.ids = ids;
    this.dataRoot = dataRoot;
    this.basePort = basePort;
  }

  static async create(options: { size?: number; basePort?: number; logLevel?: string } = {}): Promise<HttpCluster> {
    const size = options.size ?? 3;
    const basePort = options.basePort ?? 18400;
    const ids = Array.from({ length: size }, (_, i) => `node-${i + 1}`);
    const dataRoot = await mkdtemp(join(tmpdir(), 'dc-http-'));
    const cluster = new HttpCluster(ids, dataRoot, basePort);
    for (let i = 0; i < ids.length; i++) {
      await cluster.build(ids[i] as NodeId, i, options.logLevel ?? 'error');
    }
    return cluster;
  }

  private peerSpec(): string {
    return this.ids.map((id, i) => `${id}=127.0.0.1:${this.basePort + 100 + i}`).join(',');
  }

  /**
   * Members share 127.0.0.1 on different client ports here, so the derived
   * default would be wrong. Declaring apiPeers explicitly is exactly what a
   * multi-node-per-host deployment has to do.
   */
  private apiPeerSpec(): string {
    return this.ids.map((id, i) => `${id}=127.0.0.1:${this.basePort + i}`).join(',');
  }

  private async build(id: NodeId, index: number, logLevel: string): Promise<HttpMember> {
    const apiPort = this.basePort + index;
    const peerPort = this.basePort + 100 + index;
    const source = CONFIG_TEMPLATE.replace('NODE_ID', id)
      .replace('NODE_ADVERTISE', `127.0.0.1:${peerPort}`)
      .replace('CLUSTER_PEERS', this.peerSpec())
      .replace('CLUSTER_API_PEERS', this.apiPeerSpec())
      .replace('API_PORT', String(apiPort))
      .replace('PEER_PORT', String(peerPort))
      .replace('DATA_DIR', join(this.dataRoot, id).replace(/\\/g, '/'))
      .replace('logLevel: error', `logLevel: ${logLevel}`);

    const config = buildConfig(parseYaml(source, {}));
    const logger = createLogger({ level: logLevel as 'error', bindings: { node_id: id } });
    const metrics = createMetrics(id);
    const store = new KeyValueStore();
    const storage = new Storage({ dataDir: config.storage.dataDir, fsync: config.raft.fsync });
    const faults = new FaultInjector();
    const transport = new HttpRaftTransport({
      nodeId: id,
      peers: new Map(config.cluster.peers.map((p) => [p.id, p.address])),
      rpcTimeoutMs: config.raft.rpcTimeoutMs,
      breaker: config.resilience.circuitBreaker,
      metrics,
      logger,
      faults,
    });
    const raft = new RaftNode({
      nodeId: id,
      members: config.cluster.peers.map((p) => p.id),
      transport,
      storage,
      stateMachine: store,
      metrics,
      logger,
      timing: config.raft,
      faults,
    });
    const degradation = new DegradationMonitor({ metrics, logger, nodeId: id });
    const service = new ConfigService({ raft, store, metrics, logger, timeoutMs: config.server.requestTimeoutMs });
    const deps: ApiDeps = {
      config,
      raft,
      service,
      store,
      metrics,
      logger,
      transport,
      faults,
      degradation,
      startedAt: Date.now(),
    };
    const peerServer = createPeerServer({ raft, port: peerPort, logger, keepAliveTimeoutMs: 2000 });
    const apiServer = createApiServer(deps);

    await new Promise<void>((resolve, reject) => {
      peerServer.once('error', reject);
      peerServer.listen(peerPort, '127.0.0.1', resolve);
    });
    await raft.start();
    await new Promise<void>((resolve, reject) => {
      apiServer.once('error', reject);
      apiServer.listen(apiPort, '127.0.0.1', resolve);
    });

    const member: HttpMember = {
      id,
      config,
      raft,
      store,
      storage,
      metrics,
      faults,
      degradation,
      apiServer,
      peerServer,
      apiUrl: `http://127.0.0.1:${apiPort}`,
      running: true,
    };
    this.members.set(id, member);
    return member;
  }

  member(id: NodeId): HttpMember {
    const member = this.members.get(id);
    if (!member) throw new Error(`unknown member ${id}`);
    return member;
  }

  live(): HttpMember[] {
    return [...this.members.values()].filter((m) => m.running);
  }

  async request<T>(id: NodeId, method: string, path: string, body?: unknown): Promise<{ status: number; body: T }> {
    return httpJson<T>(`${this.member(id).apiUrl}${path}`, method, body);
  }

  async leaderId(timeoutMs = 8000): Promise<NodeId> {
    let leader: NodeId | null = null;
    await waitFor(
      async () => {
        const leaders = new Set<NodeId>();
        for (const member of this.live()) {
          if (member.raft.isLeader()) leaders.add(member.id);
        }
        if (leaders.size === 1) {
          leader = [...leaders][0] as NodeId;
          return true;
        }
        return false;
      },
      { timeoutMs, description: 'a single HTTP cluster leader' },
    );
    return leader as unknown as NodeId;
  }

  async kill(id: NodeId): Promise<void> {
    const member = this.member(id);
    member.running = false;
    member.degradation.stop();
    await new Promise<void>((resolve) => {
      member.apiServer.closeAllConnections?.();
      member.apiServer.close(() => resolve());
    });
    await member.raft.stop();
    await new Promise<void>((resolve) => {
      member.peerServer.closeAllConnections?.();
      member.peerServer.close(() => resolve());
    });
  }

  async stop(): Promise<void> {
    for (const member of [...this.members.values()]) {
      if (member.running) await this.kill(member.id);
    }
    await rm(this.dataRoot, { recursive: true, force: true });
  }
}

/** Minimal JSON client used by the HTTP tests. */
export async function httpJson<T>(url: string, method = 'GET', body?: unknown): Promise<{ status: number; body: T }> {
  const response = await fetch(url, {
    method,
    ...(body === undefined ? {} : { body: JSON.stringify(body), headers: { 'content-type': 'application/json' } }),
  });
  const text = await response.text();
  return { status: response.status, body: (text ? JSON.parse(text) : null) as T };
}
