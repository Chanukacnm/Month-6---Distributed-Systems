/**
 * Collates individual experiment results into a single evidence bundle.
 *
 *   node scripts/collate-results.ts
 *
 * `chaos.ts` writes `chaos-results.json` covering only the experiments that ran
 * in that invocation. When experiments are re-run individually - which happens
 * whenever a finding is fixed and only the affected experiment needs
 * re-measuring - that file no longer describes the full suite. This rebuilds it
 * from the per-experiment files, which are always the authoritative record, and
 * regenerates the human-readable summary alongside.
 */

import { readFile, readdir, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { markdownTable, round } from './lib/stats.ts';
import type { ExperimentResult } from './chaos.ts';

const RESULTS_DIR = join(dirname(fileURLToPath(import.meta.url)), '..', 'results');

function renderSummary(results: ExperimentResult[]): string {
  const lines: string[] = [
    '# Chaos experiment results (machine-generated)',
    '',
    `Collated: ${new Date().toISOString()}`,
    '',
    'Each experiment below is the most recent measured run of that experiment.',
    'Experiments re-run after a fix carry a later `startedAt` than their peers;',
    'the per-experiment JSON files are the authoritative record.',
    '',
    markdownTable(
      ['#', 'Experiment', 'Run at (UTC)', 'Duration', 'Verdict', 'Checks passed'],
      results.map((r) => [
        r.id,
        r.name,
        r.startedAt,
        `${r.durationSeconds}s`,
        r.verdict,
        `${r.checks.filter((c) => c.pass).length}/${r.checks.length}`,
      ]),
    ),
    '',
  ];

  for (const result of results) {
    lines.push(`## Experiment ${result.id}: ${result.name}`, '', `**Verdict:** ${result.verdict}`, '');
    lines.push(`**Hypothesis:** ${result.hypothesis}`, '');
    lines.push('### Method', '');
    for (const step of result.method) lines.push(`- ${step}`);
    lines.push('', '### Phases', '');
    lines.push(
      markdownTable(
        ['Phase', 'Requests', 'Errors', 'Availability', 'p50 ms', 'p95 ms', 'p99 ms', 'max ms'],
        result.phases.map((p) => [
          p.label,
          p.summary.count,
          p.summary.errors,
          `${round(p.summary.availability * 100, 3)}%`,
          p.summary.p50,
          p.summary.p95,
          p.summary.p99,
          p.summary.max,
        ]),
      ),
      '',
      '### Checks',
      '',
      markdownTable(
        ['Check', 'Expected', 'Measured', 'Result'],
        result.checks.map((c) => [c.name, c.expected, c.actual, c.pass ? 'PASS' : 'FAIL']),
      ),
      '',
      '### Measurements',
      '',
      '```json',
      JSON.stringify(result.measurements, null, 2),
      '```',
      '',
    );
    if (result.findings.length > 0) {
      lines.push('### Findings', '');
      for (const finding of result.findings) lines.push(`- ${finding}`);
      lines.push('');
    }
    if (result.evidence.length > 0) {
      lines.push('### Log evidence', '', '```', ...result.evidence, '```', '');
    }
  }
  return lines.join('\n');
}

async function main(): Promise<void> {
  const files = (await readdir(RESULTS_DIR))
    .filter((name) => /^experiment-.+\.json$/.test(name))
    .sort((a, b) => a.localeCompare(b, 'en', { numeric: true }));

  const results: ExperimentResult[] = [];
  for (const file of files) {
    results.push(JSON.parse(await readFile(join(RESULTS_DIR, file), 'utf8')) as ExperimentResult);
  }

  const passed = results.filter((r) => r.verdict === 'PASS').length;
  await writeFile(
    join(RESULTS_DIR, 'chaos-results.json'),
    JSON.stringify(
      {
        collatedAt: new Date().toISOString(),
        experiments: results.length,
        passed,
        failed: results.length - passed,
        results,
      },
      null,
      2,
    ),
    'utf8',
  );
  await writeFile(join(RESULTS_DIR, 'chaos-summary.md'), renderSummary(results), 'utf8');

  process.stdout.write(`collated ${results.length} experiment(s): ${passed} PASS, ${results.length - passed} FAIL\n`);
  for (const result of results) {
    process.stdout.write(
      `  exp ${result.id}  ${result.verdict.padEnd(4)}  ${result.checks.filter((c) => c.pass).length}/${result.checks.length} checks  ${result.startedAt}  ${result.name}\n`,
    );
  }
}

main().catch((err: unknown) => {
  process.stderr.write(`collation failed: ${(err as Error).message}\n`);
  process.exit(1);
});
