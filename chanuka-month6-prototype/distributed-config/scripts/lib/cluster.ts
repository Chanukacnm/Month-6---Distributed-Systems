/**
 * Cluster control plane for the chaos harness: reads node state over HTTP and
 * manipulates the running containers over the Docker CLI.
 */

import { execFile } from 'node:child_process';
import { request, sleep, waitUntil } from './http.ts';

export type NodeId = 'node-1' | 'node-2' | 'node-3';

export type NodeHandle = { id: NodeId; container: string; url: string };

export const NODES: NodeHandle[] = [
  { id: 'node-1', container: 'distributed-config-node-1', url: 'http://localhost:8081' },
  { id: 'node-2', container: 'distributed-config-node-2', url: 'http://localhost:8082' },
  { id: 'node-3', container: 'distributed-config-node-3', url: 'http://localhost:8083' },
];

export const LB_URL = 'http://localhost:8080';
export const NETWORK = 'config-net';

export type NodeStatus = {
  leader: string | null;
  nodes: string[];
  healthy: boolean;
  node: NodeId;
  role: 'follower' | 'candidate' | 'leader';
  term: number;
  commit_index: number;
  last_applied: number;
  last_log_index: number;
  snapshot_index: number;
  quorum_size: number;
  healthy_members: number;
  quorum_available: boolean;
  leader_changes: number;
  elections_started: number;
  last_leader_contact_ms_ago: number | null;
  peers: Array<{ id: string; match_index: number; lag_entries: number; last_contact_ms_ago: number | null; reachable: boolean }>;
  state: { digest: string; keys: number; lastApplied: number };
  degradation: { level: string; heapRatio: number; transitions: number };
  circuit_breakers: Record<string, { state: string; trips: number; shortCircuits: number }>;
};

export type Observation = { id: NodeId; reachable: boolean; status: NodeStatus | null };

export function handle(id: string): NodeHandle {
  const found = NODES.find((n) => n.id === id);
  if (!found) throw new Error(`unknown node ${id}`);
  return found;
}

export async function observe(node: NodeHandle, timeoutMs = 1500): Promise<Observation> {
  const attempt = await request<NodeStatus>(`${node.url}/status`, { timeoutMs });
  return { id: node.id, reachable: attempt.ok, status: attempt.ok ? attempt.body : null };
}

export async function observeAll(timeoutMs = 1500): Promise<Observation[]> {
  return Promise.all(NODES.map((node) => observe(node, timeoutMs)));
}

/** Leader as reported by the nodes themselves; null when they disagree or none. */
export function leaderFrom(observations: Observation[]): NodeId | null {
  const claims = observations.filter((o) => o.status?.role === 'leader').map((o) => o.id);
  return claims.length === 1 ? (claims[0] as NodeId) : null;
}

/**
 * True when any node other than `previous` is claiming leadership.
 *
 * Deliberately weaker than `leaderFrom`, which insists on exactly one claim.
 * During a handover the outgoing and incoming leaders can both appear to claim
 * it for a sampling interval, so requiring exactly one claim makes the *moment
 * of handover* easy to miss entirely - which is how the first failover
 * measurement reported "not observed" for a handover that demonstrably happened
 * (writes resumed 55ms later).
 */
export function leadershipMovedAwayFrom(observations: Observation[], previous: NodeId): boolean {
  return observations.some((o) => o.id !== previous && o.status?.role === 'leader');
}

export function leaderClaims(observations: Observation[]): Array<{ id: NodeId; term: number }> {
  return observations
    .filter((o) => o.status?.role === 'leader')
    .map((o) => ({ id: o.id, term: (o.status as NodeStatus).term }));
}

export async function currentLeader(timeoutMs = 20000): Promise<NodeId> {
  let leader: NodeId | null = null;
  await waitUntil(
    async () => {
      leader = leaderFrom(await observeAll());
      return leader !== null;
    },
    { timeoutMs, description: 'a single leader' },
  );
  return leader as unknown as NodeId;
}

/**
 * Waits until the leader reports every peer reachable and caught up.
 *
 * Use this while a write workload is running. Digest equality cannot be used
 * under load: with writes arriving every 50ms the replicas are legitimately one
 * or two entries apart at any sampling instant, so an exact-match check would
 * essentially never succeed. Replication lag from the leader's own bookkeeping
 * is the correct catch-up signal; digests are compared once the load stops.
 */
export async function waitForCaughtUp(timeoutMs = 60000, maxLagEntries = 2): Promise<number> {
  return waitUntil(
    async () => {
      const observations = await observeAll();
      if (observations.some((o) => o.status === null)) return false;
      const leader = observations.find((o) => o.status?.role === 'leader')?.status;
      if (!leader) return false;
      return leader.peers.every((peer) => peer.reachable && peer.lag_entries <= maxLagEntries);
    },
    { timeoutMs, intervalMs: 100, description: 'every follower to be reachable and caught up' },
  );
}

/** Waits until every reachable node reports the same state-machine digest. */
export async function waitForConvergence(timeoutMs = 30000): Promise<string> {
  let digest = '';
  await waitUntil(
    async () => {
      const observations = await observeAll();
      const live = observations.filter((o) => o.status !== null);
      if (live.length < NODES.length) return false;
      const digests = new Set(live.map((o) => (o.status as NodeStatus).state.digest));
      const indices = new Set(live.map((o) => (o.status as NodeStatus).last_applied));
      if (digests.size === 1 && indices.size === 1) {
        digest = [...digests][0] as string;
        return true;
      }
      return false;
    },
    { timeoutMs, intervalMs: 200, description: 'all nodes to converge on one digest' },
  );
  return digest;
}

// ---------------------------------------------------------------------------
// Docker control
// ---------------------------------------------------------------------------

export function docker(args: string[], timeoutMs = 60000): Promise<string> {
  return new Promise((resolve, reject) => {
    execFile('docker', args, { timeout: timeoutMs, windowsHide: true }, (err, stdout, stderr) => {
      if (err) {
        reject(new Error(`docker ${args.join(' ')} failed: ${stderr.trim() || err.message}`));
        return;
      }
      resolve(stdout.trim());
    });
  });
}

export const dockerStop = (container: string): Promise<string> => docker(['stop', '-t', '0', container]);
export const dockerKill = (container: string): Promise<string> => docker(['kill', container]);
export const dockerStart = (container: string): Promise<string> => docker(['start', container]);
/** Freezes the process: it keeps its sockets open but answers nothing. */
export const dockerPause = (container: string): Promise<string> => docker(['pause', container]);
export const dockerUnpause = (container: string): Promise<string> => docker(['unpause', container]);
export const dockerNetworkDisconnect = (container: string): Promise<string> =>
  docker(['network', 'disconnect', NETWORK, container]);
export const dockerNetworkConnect = (container: string, alias: string): Promise<string> =>
  docker(['network', 'connect', '--alias', alias, NETWORK, container]);
export const dockerUpdateMemory = (container: string, limit: string): Promise<string> =>
  docker(['update', `--memory=${limit}`, `--memory-swap=${limit}`, container]);
export const dockerUpdateCpus = (container: string, cpus: string): Promise<string> =>
  docker(['update', `--cpus=${cpus}`, container]);

export async function containerState(container: string): Promise<{ status: string; restarts: number; oomKilled: boolean; exitCode: number }> {
  const raw = await docker(['inspect', '--format', '{{.State.Status}}|{{.RestartCount}}|{{.State.OOMKilled}}|{{.State.ExitCode}}', container]);
  const [status, restarts, oom, exitCode] = raw.split('|');
  return {
    status: status ?? 'unknown',
    restarts: Number(restarts ?? 0),
    oomKilled: oom === 'true',
    exitCode: Number(exitCode ?? 0),
  };
}

export async function containerLogsSince(container: string, sinceIso: string, grep?: RegExp): Promise<string[]> {
  const raw = await docker(['logs', '--since', sinceIso, container]).catch(() => '');
  const lines = raw.split(/\r?\n/).filter((line) => line.trim() !== '');
  return grep ? lines.filter((line) => grep.test(line)) : lines;
}

export async function waitForContainerHealthy(container: string, timeoutMs = 60000): Promise<void> {
  await waitUntil(
    async () => {
      const state = await containerState(container).catch(() => null);
      return state?.status === 'running';
    },
    { timeoutMs, intervalMs: 250, description: `${container} to be running` },
  );
}

export async function waitForNodeReady(node: NodeHandle, timeoutMs = 60000): Promise<void> {
  await waitUntil(
    async () => (await request(`${node.url}/health`, { timeoutMs: 1000 })).ok,
    { timeoutMs, intervalMs: 200, description: `${node.id} to answer /health` },
  );
}

// ---------------------------------------------------------------------------
// Fault injection via the node's own chaos endpoints
// ---------------------------------------------------------------------------

export const injectPartition = (node: NodeHandle, peers: string[], direction: 'both' | 'inbound' | 'outbound' = 'both') =>
  request(`${node.url}/chaos/partition`, { method: 'POST', body: { peers, direction } });

export const healPartition = (node: NodeHandle) => request(`${node.url}/chaos/reset`, { method: 'POST' });

export const injectLatency = (node: NodeHandle, ms: number) =>
  request(`${node.url}/chaos/latency`, { method: 'POST', body: { ms } });

export const allocateMemory = (node: NodeHandle, mb: number) =>
  request<{ retained_mb: number; heap_ratio: number; level: string }>(`${node.url}/chaos/allocate`, {
    method: 'POST',
    body: { mb },
    timeoutMs: 20000,
  });

export const releaseMemory = (node: NodeHandle) =>
  request(`${node.url}/chaos/allocate`, { method: 'POST', body: { release: true }, timeoutMs: 20000 });

export async function resetAllFaults(): Promise<void> {
  await Promise.all(NODES.map((node) => healPartition(node).catch(() => undefined)));
}

/**
 * Samples every node's role/term at a fixed interval for the duration of an
 * experiment. This transcript is the evidence for the split-brain check: if two
 * different nodes ever claim the same term, safety was violated.
 */
export class ClusterRecorder {
  private readonly samples: Array<{ at: number; observations: Observation[] }> = [];
  private timer: NodeJS.Timeout | null = null;
  private readonly intervalMs: number;

  constructor(intervalMs = 100) {
    this.intervalMs = intervalMs;
  }

  start(): void {
    if (this.timer) return;
    // A short per-node deadline keeps the sampling cadence usable even when one
    // container is frozen and never answers.
    const tick = async (): Promise<void> => {
      const observations = await observeAll(400).catch(() => [] as Observation[]);
      this.samples.push({ at: Date.now(), observations });
    };
    void tick();
    this.timer = setInterval(() => void tick(), this.intervalMs);
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  /** Every (term -> leader) pair observed. More than one leader per term is a bug. */
  leadersByTerm(): Array<{ term: number; leaders: string[] }> {
    const map = new Map<number, Set<string>>();
    for (const sample of this.samples) {
      for (const claim of leaderClaims(sample.observations)) {
        const set = map.get(claim.term) ?? new Set<string>();
        set.add(claim.id);
        map.set(claim.term, set);
      }
    }
    return [...map.entries()].sort((a, b) => a[0] - b[0]).map(([term, leaders]) => ({ term, leaders: [...leaders] }));
  }

  splitBrainDetected(): boolean {
    return this.leadersByTerm().some((entry) => entry.leaders.length > 1);
  }

  /** Timestamp of the first sample satisfying `predicate`, or null. */
  firstWhen(predicate: (observations: Observation[]) => boolean): number | null {
    for (const sample of this.samples) {
      if (sample.observations.length > 0 && predicate(sample.observations)) return sample.at;
    }
    return null;
  }

  timeline(): Array<{ at: number; roles: Record<string, string>; terms: Record<string, number>; leader: string | null }> {
    return this.samples.map((sample) => {
      const roles: Record<string, string> = {};
      const terms: Record<string, number> = {};
      for (const observation of sample.observations) {
        roles[observation.id] = observation.status?.role ?? 'unreachable';
        if (observation.status) terms[observation.id] = observation.status.term;
      }
      return { at: sample.at, roles, terms, leader: leaderFrom(sample.observations) };
    });
  }

  count(): number {
    return this.samples.length;
  }
}

export { sleep, waitUntil };
