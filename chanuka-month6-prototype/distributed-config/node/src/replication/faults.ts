/**
 * In-process network fault injector for the consensus path.
 *
 * `docker network disconnect` can only produce symmetric, total partitions.
 * Real incidents are messier: one-way reachability, packet loss, and latency
 * spikes that stay just under the RPC deadline. This injector lets the chaos
 * harness reproduce those precisely and reproducibly, on the Raft port only, so
 * the client API stays reachable and we can observe what a *client* sees while
 * consensus is broken.
 *
 * Gated behind `chaos.enabled` and must be disabled in production.
 */

export type FaultDirection = 'outbound' | 'inbound' | 'both';

export type PartitionSpec = { peers: string[]; direction: FaultDirection };

export type FaultState = {
  blockedOutbound: string[];
  blockedInbound: string[];
  latencyMs: number;
  dropRate: number;
  frozen: boolean;
};

export class FaultInjector {
  private outbound = new Set<string>();
  private inbound = new Set<string>();
  private latency = 0;
  private drop = 0;
  private frozen = false;
  private readonly random: () => number;

  constructor(random: () => number = Math.random) {
    this.random = random;
  }

  partition(spec: PartitionSpec): void {
    for (const peer of spec.peers) {
      if (spec.direction === 'outbound' || spec.direction === 'both') this.outbound.add(peer);
      if (spec.direction === 'inbound' || spec.direction === 'both') this.inbound.add(peer);
    }
  }

  heal(peers?: string[]): void {
    if (!peers || peers.length === 0) {
      this.outbound.clear();
      this.inbound.clear();
      return;
    }
    for (const peer of peers) {
      this.outbound.delete(peer);
      this.inbound.delete(peer);
    }
  }

  setLatency(ms: number): void {
    this.latency = Math.max(0, ms);
  }

  setDropRate(rate: number): void {
    this.drop = Math.min(1, Math.max(0, rate));
  }

  /** Freezes the consensus path entirely, emulating a stop-the-world pause. */
  setFrozen(frozen: boolean): void {
    this.frozen = frozen;
  }

  reset(): void {
    this.outbound.clear();
    this.inbound.clear();
    this.latency = 0;
    this.drop = 0;
    this.frozen = false;
  }

  state(): FaultState {
    return {
      blockedOutbound: [...this.outbound].sort(),
      blockedInbound: [...this.inbound].sort(),
      latencyMs: this.latency,
      dropRate: this.drop,
      frozen: this.frozen,
    };
  }

  isBlockedOutbound(peer: string): boolean {
    return this.frozen || this.outbound.has(peer);
  }

  isBlockedInbound(peer: string): boolean {
    return this.frozen || this.inbound.has(peer);
  }

  shouldDrop(): boolean {
    return this.drop > 0 && this.random() < this.drop;
  }

  latencyMs(): number {
    return this.latency;
  }

  active(): boolean {
    return this.frozen || this.outbound.size > 0 || this.inbound.size > 0 || this.latency > 0 || this.drop > 0;
  }
}

export class NetworkBlockedError extends Error {
  readonly code = 'NETWORK_BLOCKED';

  constructor(peer: string, direction: FaultDirection) {
    super(`injected fault: ${direction} traffic to ${peer} is blocked`);
    this.name = 'NetworkBlockedError';
  }
}
