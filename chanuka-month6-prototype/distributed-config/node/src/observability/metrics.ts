/**
 * Zero-dependency Prometheus metrics registry.
 *
 * Implements the three collector types we need (counter, gauge, histogram) plus
 * the text exposition format v0.0.4 that Prometheus scrapes. Label sets are
 * keyed by a stable serialisation so cardinality stays bounded and predictable.
 */

export type Labels = Record<string, string>;

const NAME_PATTERN = /^[a-zA-Z_:][a-zA-Z0-9_:]*$/;

function labelKey(labels: Labels): string {
  const keys = Object.keys(labels).sort();
  if (keys.length === 0) return '';
  return keys.map((k) => `${k}=${labels[k]}`).join(',');
}

function renderLabels(labels: Labels, extra?: Labels): string {
  const merged = { ...labels, ...extra };
  const keys = Object.keys(merged).sort();
  if (keys.length === 0) return '';
  const body = keys
    .map((k) => `${k}="${String(merged[k]).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n')}"`)
    .join(',');
  return `{${body}}`;
}

abstract class Collector {
  readonly name: string;
  readonly help: string;
  readonly labelNames: readonly string[];

  constructor(name: string, help: string, labelNames: readonly string[] = []) {
    if (!NAME_PATTERN.test(name)) throw new Error(`invalid metric name: ${name}`);
    this.name = name;
    this.help = help;
    this.labelNames = labelNames;
  }

  protected assertLabels(labels: Labels): void {
    for (const key of Object.keys(labels)) {
      if (!this.labelNames.includes(key)) {
        throw new Error(`metric ${this.name}: unexpected label "${key}"`);
      }
    }
  }

  abstract expose(): string;
  abstract type(): string;

  protected header(): string {
    return `# HELP ${this.name} ${this.help}\n# TYPE ${this.name} ${this.type()}\n`;
  }
}

export class Counter extends Collector {
  private readonly values = new Map<string, { labels: Labels; value: number }>();

  override type(): string {
    return 'counter';
  }

  inc(labels: Labels = {}, delta = 1): void {
    if (delta < 0) throw new Error(`counter ${this.name} cannot decrease`);
    this.assertLabels(labels);
    const key = labelKey(labels);
    const existing = this.values.get(key);
    if (existing) existing.value += delta;
    else this.values.set(key, { labels, value: delta });
  }

  get(labels: Labels = {}): number {
    return this.values.get(labelKey(labels))?.value ?? 0;
  }

  override expose(): string {
    if (this.values.size === 0) return '';
    let out = this.header();
    for (const { labels, value } of this.values.values()) {
      out += `${this.name}${renderLabels(labels)} ${value}\n`;
    }
    return out;
  }
}

export class Gauge extends Collector {
  private readonly values = new Map<string, { labels: Labels; value: number }>();

  override type(): string {
    return 'gauge';
  }

  set(value: number, labels: Labels = {}): void {
    this.assertLabels(labels);
    this.values.set(labelKey(labels), { labels, value });
  }

  inc(labels: Labels = {}, delta = 1): void {
    this.set(this.get(labels) + delta, labels);
  }

  dec(labels: Labels = {}, delta = 1): void {
    this.set(this.get(labels) - delta, labels);
  }

  get(labels: Labels = {}): number {
    return this.values.get(labelKey(labels))?.value ?? 0;
  }

  remove(labels: Labels = {}): void {
    this.values.delete(labelKey(labels));
  }

  override expose(): string {
    if (this.values.size === 0) return '';
    let out = this.header();
    for (const { labels, value } of this.values.values()) {
      out += `${this.name}${renderLabels(labels)} ${value}\n`;
    }
    return out;
  }
}

export type HistogramSnapshot = {
  count: number;
  sum: number;
  buckets: Array<{ le: number; count: number }>;
};

export class Histogram extends Collector {
  readonly buckets: readonly number[];
  private readonly series = new Map<string, { labels: Labels; counts: number[]; sum: number; count: number }>();

  constructor(name: string, help: string, buckets: readonly number[], labelNames: readonly string[] = []) {
    super(name, help, labelNames);
    const sorted = [...buckets].sort((a, b) => a - b);
    if (sorted.length === 0) throw new Error(`histogram ${name} needs at least one bucket`);
    this.buckets = sorted;
  }

  override type(): string {
    return 'histogram';
  }

  observe(value: number, labels: Labels = {}): void {
    this.assertLabels(labels);
    const key = labelKey(labels);
    let series = this.series.get(key);
    if (!series) {
      series = { labels, counts: new Array(this.buckets.length).fill(0), sum: 0, count: 0 };
      this.series.set(key, series);
    }
    series.count++;
    series.sum += value;
    for (let i = 0; i < this.buckets.length; i++) {
      if (value <= (this.buckets[i] as number)) series.counts[i] = (series.counts[i] as number) + 1;
    }
  }

  snapshot(labels: Labels = {}): HistogramSnapshot {
    const series = this.series.get(labelKey(labels));
    if (!series) return { count: 0, sum: 0, buckets: this.buckets.map((le) => ({ le, count: 0 })) };
    return {
      count: series.count,
      sum: series.sum,
      buckets: this.buckets.map((le, i) => ({ le, count: series.counts[i] as number })),
    };
  }

  override expose(): string {
    if (this.series.size === 0) return '';
    let out = this.header();
    for (const series of this.series.values()) {
      for (let i = 0; i < this.buckets.length; i++) {
        out += `${this.name}_bucket${renderLabels(series.labels, { le: String(this.buckets[i]) })} ${series.counts[i]}\n`;
      }
      out += `${this.name}_bucket${renderLabels(series.labels, { le: '+Inf' })} ${series.count}\n`;
      out += `${this.name}_sum${renderLabels(series.labels)} ${series.sum}\n`;
      out += `${this.name}_count${renderLabels(series.labels)} ${series.count}\n`;
    }
    return out;
  }
}

export class Registry {
  private readonly collectors = new Map<string, Collector>();
  private readonly hooks: Array<() => void> = [];

  counter(name: string, help: string, labelNames: readonly string[] = []): Counter {
    return this.register(new Counter(name, help, labelNames));
  }

  gauge(name: string, help: string, labelNames: readonly string[] = []): Gauge {
    return this.register(new Gauge(name, help, labelNames));
  }

  histogram(name: string, help: string, buckets: readonly number[], labelNames: readonly string[] = []): Histogram {
    return this.register(new Histogram(name, help, buckets, labelNames));
  }

  /** Callback invoked immediately before exposition, for pull-style gauges. */
  onCollect(hook: () => void): void {
    this.hooks.push(hook);
  }

  private register<T extends Collector>(collector: T): T {
    if (this.collectors.has(collector.name)) {
      throw new Error(`metric already registered: ${collector.name}`);
    }
    this.collectors.set(collector.name, collector);
    return collector;
  }

  expose(): string {
    for (const hook of this.hooks) {
      try {
        hook();
      } catch {
        // A broken collector must never take down the scrape endpoint.
      }
    }
    let out = '';
    for (const collector of this.collectors.values()) out += collector.expose();
    return out;
  }
}

/** Latency buckets in seconds, chosen around the 50ms/100ms SLOs. */
export const LATENCY_BUCKETS = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 1, 2.5, 5] as const;

export type Metrics = ReturnType<typeof createMetrics>;

export function createMetrics(nodeId: string) {
  const registry = new Registry();
  const common = { node: nodeId };

  const metrics = {
    registry,
    nodeId,

    // --- consensus ---------------------------------------------------------
    leaderElections: registry.counter('raft_leader_elections_total', 'Elections started by this node', ['node', 'result']),
    leaderChanges: registry.counter('raft_leader_changes_total', 'Observed changes of the cluster leader', ['node']),
    termsObserved: registry.counter('raft_term_changes_total', 'Term increments observed by this node', ['node']),
    currentTerm: registry.gauge('raft_current_term', 'Current Raft term', ['node']),
    role: registry.gauge('raft_role', 'Raft role of this node (1 = active)', ['node', 'role']),
    isLeader: registry.gauge('raft_is_leader', '1 when this node is the leader', ['node']),
    commitIndex: registry.gauge('raft_commit_index', 'Highest log index known to be committed', ['node']),
    lastApplied: registry.gauge('raft_last_applied', 'Highest log index applied to the state machine', ['node']),
    logLastIndex: registry.gauge('raft_log_last_index', 'Last index present in the local log', ['node']),
    logSizeBytes: registry.gauge('raft_log_size_bytes', 'On-disk size of the Raft log', ['node']),
    snapshotIndex: registry.gauge('raft_snapshot_last_index', 'Last index included in the newest snapshot', ['node']),
    snapshotsTotal: registry.counter('raft_snapshots_total', 'Snapshots taken', ['node']),

    // --- replication / failure detection ----------------------------------
    replicationLagEntries: registry.gauge('raft_replication_lag_entries', 'Entries by which a follower trails the leader', ['node', 'peer']),
    replicationLagSeconds: registry.gauge('raft_replication_lag_seconds', 'Seconds since the last successful contact with a peer', ['node', 'peer']),
    peerUp: registry.gauge('raft_peer_up', '1 when the failure detector considers a peer reachable', ['node', 'peer']),
    quorumAvailable: registry.gauge('raft_quorum_available', '1 when a quorum of members is reachable', ['node']),
    healthyMembers: registry.gauge('raft_healthy_members', 'Members considered reachable, including self', ['node']),
    appendEntries: registry.counter('raft_append_entries_total', 'AppendEntries RPCs issued', ['node', 'peer', 'result']),
    rpcDuration: registry.histogram('raft_rpc_duration_seconds', 'Outbound Raft RPC duration', LATENCY_BUCKETS, ['node', 'rpc', 'peer', 'result']),
    rpcFailures: registry.counter('raft_rpc_failures_total', 'Outbound Raft RPC failures', ['node', 'rpc', 'peer', 'reason']),
    entriesReplicated: registry.counter('raft_entries_replicated_total', 'Log entries shipped to peers', ['node', 'peer']),
    entriesApplied: registry.counter('raft_entries_applied_total', 'Log entries applied to the state machine', ['node']),

    // --- client API --------------------------------------------------------
    requests: registry.counter('config_requests_total', 'Client API requests', ['node', 'method', 'route', 'status']),
    requestDuration: registry.histogram('config_request_duration_seconds', 'Client API latency', LATENCY_BUCKETS, ['node', 'method', 'route']),
    inflight: registry.gauge('config_requests_inflight', 'Client API requests in flight', ['node']),
    shedRequests: registry.counter('config_requests_shed_total', 'Requests rejected by the load shedder', ['node']),
    proposals: registry.counter('config_proposals_total', 'Write proposals submitted to Raft', ['node', 'result']),
    proposalDuration: registry.histogram('config_proposal_duration_seconds', 'Time from proposal to commit', LATENCY_BUCKETS, ['node']),
    readIndexDuration: registry.histogram('config_read_index_duration_seconds', 'Time to confirm leadership for a linearizable read', LATENCY_BUCKETS, ['node']),
    keys: registry.gauge('config_keys_total', 'Keys held in the state machine', ['node']),
    staleReads: registry.counter('config_stale_reads_total', 'Reads served from local state without a quorum check', ['node']),

    // --- resilience --------------------------------------------------------
    breakerState: registry.gauge('circuit_breaker_state', 'Circuit breaker state (0 closed, 1 half-open, 2 open)', ['node', 'peer']),
    breakerTrips: registry.counter('circuit_breaker_trips_total', 'Times a circuit breaker opened', ['node', 'peer']),
    breakerShortCircuits: registry.counter('circuit_breaker_short_circuits_total', 'Calls rejected without a network attempt', ['node', 'peer']),

    // --- process -----------------------------------------------------------
    processResidentBytes: registry.gauge('process_resident_memory_bytes', 'Resident set size', ['node']),
    processHeapUsedBytes: registry.gauge('process_heap_used_bytes', 'V8 heap in use', ['node']),
    processUptimeSeconds: registry.gauge('process_uptime_seconds', 'Process uptime', ['node']),
    memoryPressure: registry.gauge('node_memory_pressure', '1 when heap usage exceeds the degradation threshold', ['node']),
    degraded: registry.gauge('node_degraded_mode', '1 when the node has entered graceful degradation', ['node']),

    labels: common,
  };

  registry.onCollect(() => {
    const usage = process.memoryUsage();
    metrics.processResidentBytes.set(usage.rss, common);
    metrics.processHeapUsedBytes.set(usage.heapUsed, common);
    metrics.processUptimeSeconds.set(process.uptime(), common);
  });

  return metrics;
}
