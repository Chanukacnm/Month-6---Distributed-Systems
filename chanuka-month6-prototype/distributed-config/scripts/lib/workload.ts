/**
 * Continuous client workload used as the steady-state probe for every chaos
 * experiment.
 *
 * Three streams run concurrently against the load balancer:
 *
 *   durability writes - unique keys. Every 2xx response is recorded, so after
 *       the experiment we can assert that no acknowledged write was lost. This
 *       is the RPO=0 check.
 *
 *   monotonic register - one key written with strictly increasing values by a
 *       single writer. Readers must never observe a value lower than one already
 *       observed by any reader. For a single-writer register that is exactly the
 *       linearizability condition, so a violation is direct evidence of a stale
 *       read - the failure mode a naive "read from any replica" design has.
 *
 *   reads - linearizable reads of the register, which is what produces the read
 *       latency and availability numbers.
 */

import { request, sleep } from './http.ts';
import type { Sample } from './stats.ts';

export type WorkloadOptions = {
  baseUrl: string;
  keyPrefix: string;
  writeRps: number;
  readRps: number;
  writeWorkers?: number;
  readWorkers?: number;
  timeoutMs?: number;
};

export type ReadObservation = { start: number; end: number; value: number; servedBy: string | null };

export type MonotonicViolation = {
  at: number;
  observed: number;
  /** Highest value returned by a read that *completed* before this one started. */
  previousMax: number;
  previousMaxCompletedAt: number;
  servedBy: string | null;
};

export type Marker = { label: string; at: number };

export class Workload {
  readonly samples: Sample[] = [];
  readonly markers: Marker[] = [];
  readonly acknowledged = new Map<string, string>();
  readonly readObservations: ReadObservation[] = [];
  /** Populated by `stop()` from `analyseLinearizability()`. */
  monotonicViolations: MonotonicViolation[] = [];

  private running = false;
  private tasks: Array<Promise<void>> = [];
  private sequence = 0;
  private counterValue = 0;
  private observedMax = -1;
  /** Register writes re-sent after an inconclusive outcome. */
  registerRetries = 0;
  private readonly options: Required<WorkloadOptions>;

  constructor(options: WorkloadOptions) {
    this.options = {
      writeWorkers: Math.max(1, Math.min(8, Math.ceil(options.writeRps / 10))),
      readWorkers: Math.max(1, Math.min(16, Math.ceil(options.readRps / 10))),
      timeoutMs: 3000,
      ...options,
    };
  }

  get counterKey(): string {
    return `${this.options.keyPrefix}/counter`;
  }

  mark(label: string): Marker {
    const marker = { label, at: Date.now() };
    this.markers.push(marker);
    return marker;
  }

  /**
   * Seeds the monotonic register before readers start, so the first few reads
   * do not legitimately 404 and pollute the availability measurement.
   */
  async prime(): Promise<void> {
    await request(`${this.options.baseUrl}/config/${this.counterKey}`, {
      method: 'PUT',
      body: { value: '0' },
      timeoutMs: this.options.timeoutMs,
    });
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    const { writeWorkers, readWorkers, writeRps, readRps } = this.options;

    // The register writer is deliberately a single sequential worker: the
    // monotonicity invariant only holds for a single writer.
    this.tasks.push(this.registerWriterLoop(Math.max(1, Math.round(1000 / Math.max(1, writeRps / 2)))));

    const durabilityInterval = Math.max(1, Math.round((1000 * writeWorkers) / Math.max(1, writeRps / 2)));
    for (let i = 0; i < writeWorkers; i++) this.tasks.push(this.durabilityWriterLoop(durabilityInterval));

    const readInterval = Math.max(1, Math.round((1000 * readWorkers) / Math.max(1, readRps)));
    for (let i = 0; i < readWorkers; i++) this.tasks.push(this.readerLoop(readInterval));
  }

  async stop(): Promise<void> {
    this.running = false;
    await Promise.all(this.tasks);
    this.tasks = [];
    this.monotonicViolations = this.analyseLinearizability();
  }

  private record(op: 'write' | 'read', attempt: { ok: boolean; status: number; ms: number; code: string | null }): void {
    this.samples.push({ at: Date.now(), op, ok: attempt.ok, status: attempt.status, ms: attempt.ms, code: attempt.code });
  }

  private async pace(startedAt: number, intervalMs: number): Promise<void> {
    const elapsed = performance.now() - startedAt;
    const remaining = intervalMs - elapsed;
    if (remaining > 0) await sleep(remaining);
  }

  /**
   * Advances the register only after a *definitive* success, and re-sends the
   * same value after any failure.
   *
   * This is essential to the validity of the monotonicity check, and getting it
   * wrong produced a false positive worth recording. The first version
   * incremented the value on every iteration regardless of outcome. When a write
   * timed out the client did not know whether it had committed, so issuing the
   * next value immediately meant two writes to the same key could be in flight
   * at once - and if the older one committed last, the register genuinely went
   * backwards. That is a real anomaly, but it is caused by the *client* breaking
   * the single-writer precondition, not by the store serving a stale read. It
   * showed up as 4 "violations" in experiment 3, all inside the window that also
   * recorded 16 failed writes.
   *
   * Re-sending the same value makes any late duplicate a no-op with respect to
   * ordering: whichever attempt lands last writes the same value, so the
   * committed sequence is non-decreasing and a decrease observed by a reader is
   * unambiguously a stale read.
   */
  private async registerWriterLoop(intervalMs: number): Promise<void> {
    while (this.running) {
      const startedAt = performance.now();
      const value = this.counterValue + 1;
      const attempt = await request(`${this.options.baseUrl}/config/${this.counterKey}`, {
        method: 'PUT',
        body: { value: String(value) },
        timeoutMs: this.options.timeoutMs,
      });
      this.record('write', attempt);
      if (attempt.ok) {
        this.counterValue = value;
        this.acknowledged.set(this.counterKey, String(value));
      } else {
        this.registerRetries++;
      }
      await this.pace(startedAt, intervalMs);
    }
  }

  private async durabilityWriterLoop(intervalMs: number): Promise<void> {
    while (this.running) {
      const startedAt = performance.now();
      const seq = ++this.sequence;
      const key = `${this.options.keyPrefix}/k${String(seq).padStart(6, '0')}`;
      const value = `v${seq}`;
      const attempt = await request(`${this.options.baseUrl}/config/${key}`, {
        method: 'PUT',
        body: { value },
        timeoutMs: this.options.timeoutMs,
      });
      this.record('write', attempt);
      // Only 2xx counts as acknowledged. A timeout is an unknown outcome and is
      // deliberately not asserted on: the entry may or may not have committed.
      if (attempt.ok) this.acknowledged.set(key, value);
      await this.pace(startedAt, intervalMs);
    }
  }

  private async readerLoop(intervalMs: number): Promise<void> {
    while (this.running) {
      const startedAt = performance.now();
      const startedWall = Date.now();
      const attempt = await request<{ value: string }>(`${this.options.baseUrl}/config/${this.counterKey}`, {
        timeoutMs: this.options.timeoutMs,
      });
      const endedWall = Date.now();
      this.record('read', attempt);
      if (attempt.ok && attempt.body) {
        const value = Number(attempt.body.value);
        if (Number.isFinite(value)) {
          this.readObservations.push({ start: startedWall, end: endedWall, value, servedBy: attempt.servedBy });
        }
      }
      await this.pace(startedAt, intervalMs);
    }
  }

  /**
   * Checks the register for stale reads, respecting real-time precedence.
   *
   * This is subtler than it first looks, and the naive version produces false
   * positives. Linearizability only orders operations that do **not** overlap in
   * time: if read A and read B are concurrent, B is allowed to return an older
   * value than A. Comparing every read against a running maximum - the first
   * implementation here - therefore flags legal histories as violations as soon
   * as latencies spread out, which is exactly what happens during a fault. It
   * reported 4-6 "violations" per partition experiment, every one of them inside
   * the window where read latency exceeded a second.
   *
   * The sound check is: for a read R, compare its value against the highest
   * value returned by any read that *completed before R started*. Those reads
   * genuinely precede R in real time, so a linearizable register can never go
   * backwards between them.
   */
  analyseLinearizability(): MonotonicViolation[] {
    const violations: MonotonicViolation[] = [];
    const byEnd = [...this.readObservations].sort((a, b) => a.end - b.end);

    // prefixMax[i] = highest value among byEnd[0..i]
    const prefixMax: number[] = [];
    const prefixMaxEnd: number[] = [];
    let runningMax = Number.NEGATIVE_INFINITY;
    let runningMaxEnd = 0;
    for (const observation of byEnd) {
      if (observation.value > runningMax) {
        runningMax = observation.value;
        runningMaxEnd = observation.end;
      }
      prefixMax.push(runningMax);
      prefixMaxEnd.push(runningMaxEnd);
    }

    for (const read of this.readObservations) {
      // Index of the last read that finished strictly before this one began.
      let low = 0;
      let high = byEnd.length - 1;
      let candidate = -1;
      while (low <= high) {
        const mid = (low + high) >> 1;
        if ((byEnd[mid] as ReadObservation).end <= read.start) {
          candidate = mid;
          low = mid + 1;
        } else {
          high = mid - 1;
        }
      }
      if (candidate < 0) continue;
      const mustBeAtLeast = prefixMax[candidate] as number;
      if (read.value < mustBeAtLeast) {
        violations.push({
          at: read.end,
          observed: read.value,
          previousMax: mustBeAtLeast,
          previousMaxCompletedAt: prefixMaxEnd[candidate] as number,
          servedBy: read.servedBy,
        });
      }
    }
    return violations;
  }

  /** Samples within [from, to). */
  slice(from: number, to: number): Sample[] {
    return this.samples.filter((s) => s.at >= from && s.at < to);
  }

  sliceFrom(from: number): Sample[] {
    return this.samples.filter((s) => s.at >= from);
  }

  acknowledgedCount(): number {
    return this.acknowledged.size;
  }
}

/**
 * Verifies every acknowledged write is present with the expected value on every
 * node, reading locally so the check exercises each replica's own state rather
 * than being answered by the leader three times.
 */
export async function verifyDurability(
  nodeUrls: Array<{ id: string; url: string }>,
  acknowledged: Map<string, string>,
  options: { sampleSize?: number; timeoutMs?: number } = {},
): Promise<{ checked: number; missing: Array<{ node: string; key: string; expected: string; actual: string | null }> }> {
  const entries = [...acknowledged.entries()];
  const sampleSize = Math.min(options.sampleSize ?? entries.length, entries.length);
  // Deterministic spread across the whole key range rather than the tail only.
  const step = Math.max(1, Math.floor(entries.length / Math.max(1, sampleSize)));
  const selected = entries.filter((_, i) => i % step === 0).slice(0, sampleSize);

  const missing: Array<{ node: string; key: string; expected: string; actual: string | null }> = [];
  for (const node of nodeUrls) {
    for (const [key, expected] of selected) {
      const attempt = await request<{ value: string }>(`${node.url}/config/${key}?consistency=stale`, {
        timeoutMs: options.timeoutMs ?? 3000,
      });
      const actual = attempt.ok ? (attempt.body?.value ?? null) : null;
      if (actual !== expected) missing.push({ node: node.id, key, expected, actual });
    }
  }
  return { checked: selected.length * nodeUrls.length, missing };
}
