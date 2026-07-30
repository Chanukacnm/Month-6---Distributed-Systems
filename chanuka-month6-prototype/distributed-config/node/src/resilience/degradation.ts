/**
 * Memory-pressure watchdog and graceful-degradation switch.
 *
 * A config service that OOM-kills under load takes its Raft vote with it, so the
 * failure is not "one node slow" but "cluster closer to losing quorum". The
 * watchdog samples heap usage and, past a threshold, sheds the *optional* work
 * first so the node stays a useful voter:
 *
 *   degraded:  reject writes (503 + Retry-After), keep voting, keep serving
 *              reads, force log compaction to release retained entries
 *   critical:  additionally refuse list/scan requests, which are the only
 *              unbounded allocations in the read path
 *
 * Losing writes on one node costs nothing (clients retry against the leader);
 * losing the node costs a third of the cluster's fault tolerance.
 */

import v8 from 'node:v8';
import type { Logger } from '../observability/logger.ts';
import type { Metrics } from '../observability/metrics.ts';

export type DegradationLevel = 'normal' | 'degraded' | 'critical';

export type DegradationOptions = {
  metrics: Metrics;
  logger: Logger;
  nodeId: string;
  /** Heap-used fraction of the heap limit that triggers degradation. */
  degradedThreshold?: number;
  criticalThreshold?: number;
  sampleIntervalMs?: number;
  /** Edge-triggered: invoked once when entering degraded mode. For one-shot work. */
  onDegraded?: () => void;
  /**
   * Level-triggered: invoked on every sample with the current level.
   *
   * Needed for anything that must remain true for as long as the node is
   * degraded. Leader stepdown is the motivating case: an edge-triggered hook
   * hands leadership away once, but says nothing about a node that *becomes*
   * leader later while still degraded. Chaos experiment 5 measured that gap as
   * 100% of writes failing, because every node forwards writes to the leader and
   * the leader was shedding them.
   */
  onSample?: (level: DegradationLevel) => void;
};

export class DegradationMonitor {
  private level: DegradationLevel = 'normal';
  private timer: NodeJS.Timeout | null = null;
  private lastRatio = 0;
  private transitions = 0;

  private readonly metrics: Metrics;
  private readonly logger: Logger;
  private readonly nodeId: string;
  private readonly degradedThreshold: number;
  private readonly criticalThreshold: number;
  private readonly sampleIntervalMs: number;
  private readonly onDegraded: (() => void) | undefined;
  private readonly onSample: ((level: DegradationLevel) => void) | undefined;

  constructor(options: DegradationOptions) {
    this.metrics = options.metrics;
    this.logger = options.logger;
    this.nodeId = options.nodeId;
    this.degradedThreshold = options.degradedThreshold ?? 0.8;
    this.criticalThreshold = options.criticalThreshold ?? 0.92;
    this.sampleIntervalMs = options.sampleIntervalMs ?? 1000;
    this.onDegraded = options.onDegraded;
    this.onSample = options.onSample;
  }

  start(): void {
    if (this.timer) return;
    this.sample();
    this.timer = setInterval(() => this.sample(), this.sampleIntervalMs);
    if (typeof this.timer.unref === 'function') this.timer.unref();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  /** Heap used as a fraction of the V8 heap size limit. */
  heapRatio(): number {
    const stats = v8.getHeapStatistics();
    const limit = stats.heap_size_limit || 1;
    return stats.used_heap_size / limit;
  }

  private classify(ratio: number): DegradationLevel {
    if (ratio >= this.criticalThreshold) return 'critical';
    if (ratio >= this.degradedThreshold) return 'degraded';
    return 'normal';
  }

  private levelCode(level: DegradationLevel): number {
    if (level === 'critical') return 2;
    if (level === 'degraded') return 1;
    return 0;
  }

  sample(): DegradationLevel {
    const ratio = this.heapRatio();
    this.lastRatio = ratio;
    const next = this.classify(ratio);

    if (next !== this.level) {
      const previous = this.level;
      this.level = next;
      this.transitions++;
      const fields = { from: previous, to: next, heap_ratio: Number(ratio.toFixed(3)) };
      if (next === 'normal') this.logger.info('memory pressure cleared', fields);
      else this.logger.error('entering degraded mode due to memory pressure', fields);
      if (next !== 'normal' && previous === 'normal') {
        try {
          this.onDegraded?.();
        } catch (err) {
          this.logger.warn('degradation hook failed', { err });
        }
      }
    }

    this.metrics.memoryPressure.set(next === 'normal' ? 0 : 1, { node: this.nodeId });
    this.metrics.degraded.set(this.levelCode(next), { node: this.nodeId });

    try {
      this.onSample?.(this.level);
    } catch (err) {
      this.logger.warn('degradation sample hook failed', { err });
    }
    return this.level;
  }

  current(): DegradationLevel {
    return this.level;
  }

  /** Writes are shed in degraded and critical modes. */
  writesAllowed(): boolean {
    return this.level === 'normal';
  }

  /** Unbounded scans are only refused at critical pressure. */
  scansAllowed(): boolean {
    return this.level !== 'critical';
  }

  snapshot(): { level: DegradationLevel; heapRatio: number; transitions: number; thresholds: { degraded: number; critical: number } } {
    return {
      level: this.level,
      heapRatio: Number(this.lastRatio.toFixed(4)),
      transitions: this.transitions,
      thresholds: { degraded: this.degradedThreshold, critical: this.criticalThreshold },
    };
  }
}
