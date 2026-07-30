import { readFile } from 'node:fs/promises';
import { parseYaml, type YamlValue } from './yaml.ts';

export type PeerConfig = { id: string; address: string };

export type NodeConfig = {
  node: { id: string; advertise: string };
  cluster: {
    peers: PeerConfig[];
    /** Explicit client API addresses; null means "derive from peer host". */
    apiPeers: PeerConfig[] | null;
  };
  server: {
    apiPort: number;
    peerPort: number;
    keepAliveTimeoutMs: number;
    requestTimeoutMs: number;
    maxConcurrentRequests: number;
  };
  raft: {
    heartbeatIntervalMs: number;
    electionTimeoutMinMs: number;
    electionTimeoutMaxMs: number;
    rpcTimeoutMs: number;
    failureDetectorTimeoutMs: number;
    checkQuorumTimeoutMs: number;
    preVote: boolean;
    maxEntriesPerAppend: number;
    snapshotThresholdEntries: number;
    fsync: boolean;
  };
  storage: { dataDir: string };
  resilience: {
    circuitBreaker: {
      enabled: boolean;
      failureThreshold: number;
      openMs: number;
      halfOpenSuccesses: number;
    };
  };
  chaos: { enabled: boolean };
  observability: { logLevel: string; metricsEnabled: boolean };
};

function asRecord(value: YamlValue, path: string): Record<string, YamlValue> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error(`config: expected a mapping at "${path}"`);
  }
  return value as Record<string, YamlValue>;
}

function pick(root: Record<string, YamlValue>, path: string): YamlValue {
  const segments = path.split('.');
  let cursor: YamlValue = root;
  for (const segment of segments) {
    cursor = asRecord(cursor, segment)[segment] ?? null;
  }
  return cursor;
}

/** Returns null for a missing or empty value instead of throwing. */
function optionalStr(root: Record<string, YamlValue>, path: string): string | null {
  const value = pick(root, path);
  if (value === null || value === undefined || value === '') return null;
  return String(value);
}

function str(root: Record<string, YamlValue>, path: string): string {
  const value = pick(root, path);
  if (typeof value === 'string' && value !== '') return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  throw new Error(`config: "${path}" must be a non-empty string`);
}

function num(root: Record<string, YamlValue>, path: string): number {
  const value = pick(root, path);
  const parsed = typeof value === 'number' ? value : Number(value);
  if (!Number.isFinite(parsed)) throw new Error(`config: "${path}" must be a number, got ${JSON.stringify(value)}`);
  return parsed;
}

function bool(root: Record<string, YamlValue>, path: string): boolean {
  const value = pick(root, path);
  if (typeof value === 'boolean') return value;
  if (value === 'true') return true;
  if (value === 'false') return false;
  throw new Error(`config: "${path}" must be a boolean, got ${JSON.stringify(value)}`);
}

/** Parses `id=host:port,id=host:port` into a peer list. */
export function parsePeers(spec: string): PeerConfig[] {
  const peers = spec
    .split(',')
    .map((chunk) => chunk.trim())
    .filter((chunk) => chunk !== '')
    .map((chunk) => {
      const eq = chunk.indexOf('=');
      if (eq <= 0) throw new Error(`config: malformed peer "${chunk}", expected id=host:port`);
      const id = chunk.slice(0, eq).trim();
      const address = chunk.slice(eq + 1).trim();
      if (!id || !address.includes(':')) throw new Error(`config: malformed peer "${chunk}"`);
      return { id, address };
    });
  const ids = new Set(peers.map((p) => p.id));
  if (ids.size !== peers.length) throw new Error('config: duplicate peer ids in cluster.peers');
  return peers;
}

export function buildConfig(raw: YamlValue): NodeConfig {
  const root = asRecord(raw, '<root>');
  const apiPeersSpec = optionalStr(root, 'cluster.apiPeers');
  const config: NodeConfig = {
    node: { id: str(root, 'node.id'), advertise: str(root, 'node.advertise') },
    cluster: {
      peers: parsePeers(str(root, 'cluster.peers')),
      apiPeers: apiPeersSpec === null ? null : parsePeers(apiPeersSpec),
    },
    server: {
      apiPort: num(root, 'server.apiPort'),
      peerPort: num(root, 'server.peerPort'),
      keepAliveTimeoutMs: num(root, 'server.keepAliveTimeoutMs'),
      requestTimeoutMs: num(root, 'server.requestTimeoutMs'),
      maxConcurrentRequests: num(root, 'server.maxConcurrentRequests'),
    },
    raft: {
      heartbeatIntervalMs: num(root, 'raft.heartbeatIntervalMs'),
      electionTimeoutMinMs: num(root, 'raft.electionTimeoutMinMs'),
      electionTimeoutMaxMs: num(root, 'raft.electionTimeoutMaxMs'),
      rpcTimeoutMs: num(root, 'raft.rpcTimeoutMs'),
      failureDetectorTimeoutMs: num(root, 'raft.failureDetectorTimeoutMs'),
      checkQuorumTimeoutMs: num(root, 'raft.checkQuorumTimeoutMs'),
      preVote: bool(root, 'raft.preVote'),
      maxEntriesPerAppend: num(root, 'raft.maxEntriesPerAppend'),
      snapshotThresholdEntries: num(root, 'raft.snapshotThresholdEntries'),
      fsync: bool(root, 'raft.fsync'),
    },
    storage: { dataDir: str(root, 'storage.dataDir') },
    resilience: {
      circuitBreaker: {
        enabled: bool(root, 'resilience.circuitBreaker.enabled'),
        failureThreshold: num(root, 'resilience.circuitBreaker.failureThreshold'),
        openMs: num(root, 'resilience.circuitBreaker.openMs'),
        halfOpenSuccesses: num(root, 'resilience.circuitBreaker.halfOpenSuccesses'),
      },
    },
    chaos: { enabled: bool(root, 'chaos.enabled') },
    observability: {
      logLevel: str(root, 'observability.logLevel'),
      metricsEnabled: bool(root, 'observability.metricsEnabled'),
    },
  };
  validate(config);
  return config;
}

/**
 * Fails fast on timing configurations that would make Raft unsafe or
 * pathologically unstable. These invariants come straight from the Raft paper
 * (§5.6, "Timing and availability"):
 *
 *   broadcastTime << electionTimeout << MTBF
 */
export function validate(config: NodeConfig): void {
  const { raft, cluster, node } = config;
  const errors: string[] = [];

  if (!cluster.peers.some((p) => p.id === node.id)) {
    errors.push(`cluster.peers must include this node ("${node.id}"); got [${cluster.peers.map((p) => p.id).join(', ')}]`);
  }
  if (cluster.peers.length < 3) {
    errors.push(`cluster.peers must contain at least 3 members to tolerate a single failure, got ${cluster.peers.length}`);
  }
  if (raft.electionTimeoutMinMs >= raft.electionTimeoutMaxMs) {
    errors.push('raft.electionTimeoutMinMs must be < raft.electionTimeoutMaxMs so that timeouts are randomised');
  }
  if (raft.heartbeatIntervalMs * 3 > raft.electionTimeoutMinMs) {
    errors.push(
      `raft.electionTimeoutMinMs (${raft.electionTimeoutMinMs}ms) must be at least 3x ` +
        `raft.heartbeatIntervalMs (${raft.heartbeatIntervalMs}ms) to avoid spurious elections`,
    );
  }
  if (raft.rpcTimeoutMs >= raft.electionTimeoutMinMs) {
    errors.push('raft.rpcTimeoutMs must be < raft.electionTimeoutMinMs so a slow RPC cannot outlive an election');
  }
  if (raft.checkQuorumTimeoutMs < raft.electionTimeoutMaxMs) {
    errors.push('raft.checkQuorumTimeoutMs must be >= raft.electionTimeoutMaxMs to avoid leaders stepping down needlessly');
  }
  if (raft.maxEntriesPerAppend < 1) errors.push('raft.maxEntriesPerAppend must be >= 1');
  if (config.server.apiPort === config.server.peerPort) {
    errors.push('server.apiPort and server.peerPort must differ');
  }
  if (cluster.apiPeers) {
    const declared = new Set(cluster.apiPeers.map((p) => p.id));
    const missing = cluster.peers.filter((p) => !declared.has(p.id)).map((p) => p.id);
    if (missing.length > 0) {
      errors.push(`cluster.apiPeers must cover every member; missing [${missing.join(', ')}]`);
    }
  }

  if (errors.length > 0) {
    throw new Error(`invalid configuration:\n  - ${errors.join('\n  - ')}`);
  }
}

export async function loadConfig(path: string, env: NodeJS.ProcessEnv = process.env): Promise<NodeConfig> {
  const source = await readFile(path, 'utf8');
  return buildConfig(parseYaml(source, env));
}

/** Quorum size for a cluster of `n` members: the smallest strict majority. */
export function quorum(memberCount: number): number {
  return Math.floor(memberCount / 2) + 1;
}
