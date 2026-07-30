/**
 * Standalone load generator.
 *
 *   node scripts/load.ts --duration 60 --write-rps 50 --read-rps 100
 *   node scripts/load.ts --url http://localhost:8081 --duration 30
 *
 * Prints a latency/availability summary plus a per-second timeline, and exits
 * non-zero if the run breached the SLOs (write p99 < 100ms, read p99 < 50ms,
 * availability >= 99.9%). Used both for baselining and as a smoke test after a
 * deploy.
 */

import { LB_URL, NODES } from './lib/cluster.ts';
import { markdownTable, round, summarize, timeline } from './lib/stats.ts';
import { Workload, verifyDurability } from './lib/workload.ts';

function arg(name: string, fallback: string): string {
  const index = process.argv.indexOf(`--${name}`);
  return index !== -1 ? (process.argv[index + 1] ?? fallback) : fallback;
}

const SLO = { availability: 0.999, writeP99Ms: 100, readP99Ms: 50 };

async function main(): Promise<void> {
  const baseUrl = arg('url', LB_URL);
  const durationSeconds = Number(arg('duration', '30'));
  const writeRps = Number(arg('write-rps', '20'));
  const readRps = Number(arg('read-rps', '40'));
  const verify = arg('verify', 'true') !== 'false';

  process.stdout.write(
    `load: ${durationSeconds}s against ${baseUrl} at ${writeRps} writes/s + ${readRps} linearizable reads/s\n\n`,
  );

  const workload = new Workload({ baseUrl, keyPrefix: 'load', writeRps, readRps });
  await workload.prime();
  const startedAt = Date.now();
  workload.start();
  await new Promise((resolve) => setTimeout(resolve, durationSeconds * 1000));
  await workload.stop();

  const writes = workload.samples.filter((s) => s.op === 'write');
  const reads = workload.samples.filter((s) => s.op === 'read');
  const overall = summarize(workload.samples);
  const writeStats = summarize(writes);
  const readStats = summarize(reads);

  process.stdout.write(
    markdownTable(
      ['Stream', 'Requests', 'Errors', 'Availability', 'p50 ms', 'p95 ms', 'p99 ms', 'max ms', 'rps'],
      [
        ['writes', writeStats.count, writeStats.errors, `${round(writeStats.availability * 100, 3)}%`, writeStats.p50, writeStats.p95, writeStats.p99, writeStats.max, round(writeStats.count / durationSeconds, 1)],
        ['reads', readStats.count, readStats.errors, `${round(readStats.availability * 100, 3)}%`, readStats.p50, readStats.p95, readStats.p99, readStats.max, round(readStats.count / durationSeconds, 1)],
        ['all', overall.count, overall.errors, `${round(overall.availability * 100, 3)}%`, overall.p50, overall.p95, overall.p99, overall.max, round(overall.count / durationSeconds, 1)],
      ],
    ),
  );
  process.stdout.write('\n\n');

  if (overall.errors > 0) {
    process.stdout.write(`errors by code: ${JSON.stringify(overall.errorsByCode)}\n\n`);
  }
  process.stdout.write(`stale reads observed (monotonicity violations): ${workload.monotonicViolations.length}\n`);

  const buckets = timeline(workload.samples, startedAt);
  const bad = buckets.filter((b) => b.errors > 0);
  if (bad.length > 0) {
    process.stdout.write(`\nseconds with errors: ${bad.map((b) => `${b.second}s(${b.errors})`).join(' ')}\n`);
  }

  if (verify) {
    const durability = await verifyDurability(NODES, workload.acknowledged, { sampleSize: 200 });
    process.stdout.write(
      `\ndurability: ${durability.checked} checks across ${NODES.length} nodes, ${durability.missing.length} missing\n`,
    );
    if (durability.missing.length > 0) {
      process.stdout.write(`${JSON.stringify(durability.missing.slice(0, 10), null, 2)}\n`);
    }
  }

  const breaches: string[] = [];
  if (overall.availability < SLO.availability) breaches.push(`availability ${round(overall.availability * 100, 3)}% < ${SLO.availability * 100}%`);
  if (writeStats.p99 > SLO.writeP99Ms) breaches.push(`write p99 ${writeStats.p99}ms > ${SLO.writeP99Ms}ms`);
  if (readStats.p99 > SLO.readP99Ms) breaches.push(`read p99 ${readStats.p99}ms > ${SLO.readP99Ms}ms`);
  if (workload.monotonicViolations.length > 0) breaches.push(`${workload.monotonicViolations.length} stale reads`);

  process.stdout.write(`\nSLO check: ${breaches.length === 0 ? 'PASS' : `FAIL (${breaches.join('; ')})`}\n`);
  if (breaches.length > 0) process.exitCode = 1;
}

main().catch((err: unknown) => {
  process.stderr.write(`load generator failed: ${(err as Error).message}\n`);
  process.exit(1);
});
