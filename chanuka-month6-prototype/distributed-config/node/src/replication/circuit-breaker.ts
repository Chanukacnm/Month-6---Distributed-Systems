/**
 * Per-peer circuit breaker.
 *
 * Purpose in this system is specifically cascade prevention: when a peer is
 * down or slow, every outbound RPC otherwise burns a socket plus the full
 * `rpcTimeoutMs` budget. At heartbeat cadence that is a steady leak of file
 * descriptors and event-loop work on the *healthy* node, i.e. the failure of
 * one member degrades the survivors. An open breaker converts that into an
 * immediate local rejection.
 *
 * The breaker is deliberately short-lived (`openMs` on the order of a heartbeat
 * interval) because Raft must notice recovery quickly. Half-open probes are
 * capped at one in flight so a recovering peer is not thundered.
 *
 *   closed --failureThreshold consecutive failures--> open
 *   open --openMs elapsed--> half-open
 *   half-open --halfOpenSuccesses--> closed
 *   half-open --any failure--> open
 */

export type BreakerState = 'closed' | 'half-open' | 'open';

export const BREAKER_STATE_CODE: Record<BreakerState, number> = { closed: 0, 'half-open': 1, open: 2 };

export type CircuitBreakerOptions = {
  failureThreshold: number;
  openMs: number;
  halfOpenSuccesses: number;
  clock?: () => number;
  onStateChange?: (from: BreakerState, to: BreakerState) => void;
};

export class CircuitOpenError extends Error {
  readonly code = 'CIRCUIT_OPEN';
  readonly retryAfterMs: number;

  constructor(retryAfterMs: number) {
    super(`circuit open, retry in ${retryAfterMs}ms`);
    this.name = 'CircuitOpenError';
    this.retryAfterMs = retryAfterMs;
  }
}

export class CircuitBreaker {
  private state: BreakerState = 'closed';
  private consecutiveFailures = 0;
  private halfOpenSuccessCount = 0;
  private halfOpenProbeInFlight = false;
  private openedAt = 0;
  private tripCount = 0;
  private shortCircuitCount = 0;

  private readonly failureThreshold: number;
  private readonly openMs: number;
  private readonly halfOpenSuccesses: number;
  private readonly clock: () => number;
  private readonly onStateChange?: (from: BreakerState, to: BreakerState) => void;

  constructor(options: CircuitBreakerOptions) {
    this.failureThreshold = Math.max(1, options.failureThreshold);
    this.openMs = Math.max(1, options.openMs);
    this.halfOpenSuccesses = Math.max(1, options.halfOpenSuccesses);
    this.clock = options.clock ?? Date.now;
    this.onStateChange = options.onStateChange;
  }

  currentState(): BreakerState {
    this.maybeHalfOpen();
    return this.state;
  }

  stats(): { state: BreakerState; consecutiveFailures: number; trips: number; shortCircuits: number } {
    return {
      state: this.currentState(),
      consecutiveFailures: this.consecutiveFailures,
      trips: this.tripCount,
      shortCircuits: this.shortCircuitCount,
    };
  }

  private transition(to: BreakerState): void {
    if (this.state === to) return;
    const from = this.state;
    this.state = to;
    if (to === 'open') {
      this.openedAt = this.clock();
      this.tripCount++;
      this.halfOpenProbeInFlight = false;
      this.halfOpenSuccessCount = 0;
    }
    if (to === 'half-open') {
      this.halfOpenSuccessCount = 0;
      this.halfOpenProbeInFlight = false;
    }
    if (to === 'closed') {
      this.consecutiveFailures = 0;
      this.halfOpenSuccessCount = 0;
      this.halfOpenProbeInFlight = false;
    }
    this.onStateChange?.(from, to);
  }

  private maybeHalfOpen(): void {
    if (this.state === 'open' && this.clock() - this.openedAt >= this.openMs) {
      this.transition('half-open');
    }
  }

  /** True when a call may proceed. Reserves the single half-open probe slot. */
  tryAcquire(): boolean {
    this.maybeHalfOpen();
    if (this.state === 'open') {
      this.shortCircuitCount++;
      return false;
    }
    if (this.state === 'half-open') {
      if (this.halfOpenProbeInFlight) {
        this.shortCircuitCount++;
        return false;
      }
      this.halfOpenProbeInFlight = true;
    }
    return true;
  }

  retryAfterMs(): number {
    if (this.state !== 'open') return 0;
    return Math.max(0, this.openMs - (this.clock() - this.openedAt));
  }

  recordSuccess(): void {
    this.consecutiveFailures = 0;
    if (this.state === 'half-open') {
      this.halfOpenProbeInFlight = false;
      this.halfOpenSuccessCount++;
      if (this.halfOpenSuccessCount >= this.halfOpenSuccesses) this.transition('closed');
      return;
    }
    if (this.state === 'open') this.transition('closed');
  }

  recordFailure(): void {
    this.consecutiveFailures++;
    if (this.state === 'half-open') {
      this.transition('open');
      return;
    }
    if (this.state === 'closed' && this.consecutiveFailures >= this.failureThreshold) {
      this.transition('open');
    }
  }

  /** Wraps a call with the breaker. Throws CircuitOpenError without calling `fn` when open. */
  async execute<T>(fn: () => Promise<T>): Promise<T> {
    if (!this.tryAcquire()) throw new CircuitOpenError(this.retryAfterMs());
    try {
      const result = await fn();
      this.recordSuccess();
      return result;
    } catch (err) {
      this.recordFailure();
      throw err;
    }
  }
}
