/** Latency and availability statistics for the chaos experiments. */

export type Sample = {
  /** Epoch ms when the request completed. */
  at: number;
  op: 'write' | 'read';
  ok: boolean;
  status: number;
  ms: number;
  code: string | null;
};

export type Summary = {
  count: number;
  ok: number;
  errors: number;
  errorRate: number;
  availability: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
  mean: number;
  /** Error counts keyed by application code or HTTP status. */
  errorsByCode: Record<string, number>;
};

/**
 * Nearest-rank percentile on the sorted sample set. With a few thousand samples
 * per phase this is exact, unlike a bucketed estimate, which matters when the
 * numbers are quoted against a 100ms SLO.
 */
export function percentile(sortedValues: number[], p: number): number {
  if (sortedValues.length === 0) return 0;
  const rank = Math.ceil((p / 100) * sortedValues.length);
  const index = Math.min(sortedValues.length - 1, Math.max(0, rank - 1));
  return sortedValues[index] as number;
}

export function summarize(samples: Sample[]): Summary {
  const count = samples.length;
  if (count === 0) {
    return { count: 0, ok: 0, errors: 0, errorRate: 0, availability: 1, p50: 0, p95: 0, p99: 0, max: 0, mean: 0, errorsByCode: {} };
  }
  const ok = samples.filter((s) => s.ok).length;
  const errors = count - ok;
  const errorsByCode: Record<string, number> = {};
  for (const sample of samples) {
    if (sample.ok) continue;
    const key = sample.code ?? `HTTP_${sample.status}`;
    errorsByCode[key] = (errorsByCode[key] ?? 0) + 1;
  }
  // Latency percentiles are computed over successful requests only: a timed-out
  // request's duration measures the client deadline, not the service.
  const durations = samples
    .filter((s) => s.ok)
    .map((s) => s.ms)
    .sort((a, b) => a - b);
  const sum = durations.reduce((acc, value) => acc + value, 0);
  return {
    count,
    ok,
    errors,
    errorRate: errors / count,
    availability: ok / count,
    p50: round(percentile(durations, 50)),
    p95: round(percentile(durations, 95)),
    p99: round(percentile(durations, 99)),
    max: round(durations.at(-1) ?? 0),
    mean: round(durations.length > 0 ? sum / durations.length : 0),
    errorsByCode,
  };
}

export type Bucket = { second: number; total: number; ok: number; errors: number; p99: number; codes: Record<string, number> };

/** One-second buckets, used to locate the exact window of unavailability. */
export function timeline(samples: Sample[], originMs: number): Bucket[] {
  const buckets = new Map<number, Sample[]>();
  for (const sample of samples) {
    const second = Math.floor((sample.at - originMs) / 1000);
    const list = buckets.get(second);
    if (list) list.push(sample);
    else buckets.set(second, [sample]);
  }
  return [...buckets.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([second, list]) => {
      const summary = summarize(list);
      return { second, total: summary.count, ok: summary.ok, errors: summary.errors, p99: summary.p99, codes: summary.errorsByCode };
    });
}

/** Seconds in which at least one request failed - the observed impact window. */
export function impactWindow(buckets: Bucket[]): { firstErrorSecond: number | null; lastErrorSecond: number | null; secondsWithErrors: number } {
  const withErrors = buckets.filter((b) => b.errors > 0);
  return {
    firstErrorSecond: withErrors[0]?.second ?? null,
    lastErrorSecond: withErrors.at(-1)?.second ?? null,
    secondsWithErrors: withErrors.length,
  };
}

export function round(value: number, digits = 2): number {
  const factor = 10 ** digits;
  return Math.round(value * factor) / factor;
}

/** Fixed-width markdown table rows, so results paste straight into the report. */
export function markdownTable(headers: string[], rows: Array<Array<string | number>>): string {
  const head = `| ${headers.join(' | ')} |`;
  const divider = `|${headers.map(() => '---').join('|')}|`;
  const body = rows.map((row) => `| ${row.map((cell) => String(cell)).join(' | ')} |`).join('\n');
  return [head, divider, body].join('\n');
}
