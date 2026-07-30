/**
 * Tests for the chaos harness's own linearizability checker.
 *
 * Every "no stale read observed" claim in the chaos report rests on this
 * analysis, so the checker itself needs to be shown both sound (it flags a real
 * violation) and precise (it does not flag a legal concurrent history). The first
 * version of it was neither, and reported 4-6 false violations per partition
 * experiment.
 */

import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Workload } from '../../scripts/lib/workload.ts';

function analyse(reads: Array<{ start: number; end: number; value: number }>) {
  const workload = new Workload({ baseUrl: 'http://unused', keyPrefix: 'test', writeRps: 1, readRps: 1 });
  for (const read of reads) workload.readObservations.push({ ...read, servedBy: 'node-1' });
  return workload.analyseLinearizability();
}

describe('linearizability analysis of a single-writer register', () => {
  it('accepts an empty history', () => {
    assert.deepEqual(analyse([]), []);
  });

  it('accepts a non-overlapping, non-decreasing history', () => {
    const violations = analyse([
      { start: 0, end: 10, value: 1 },
      { start: 20, end: 30, value: 2 },
      { start: 40, end: 50, value: 2 },
      { start: 60, end: 70, value: 7 },
    ]);
    assert.deepEqual(violations, []);
  });

  it('flags a read that goes backwards after a strictly earlier read', () => {
    // The read returning 3 starts at 20, after the read returning 5 completed at
    // 10. Those two do not overlap, so this is a genuine stale read.
    const violations = analyse([
      { start: 0, end: 10, value: 5 },
      { start: 20, end: 30, value: 3 },
    ]);
    assert.equal(violations.length, 1);
    assert.equal(violations[0]?.observed, 3);
    assert.equal(violations[0]?.previousMax, 5);
  });

  it('does NOT flag concurrent reads that return values out of order', () => {
    // A starts first but finishes last, and returns an older value. A and B
    // overlap in real time, so no ordering is required between them: this is a
    // legal linearizable history and the classic false positive.
    const violations = analyse([
      { start: 0, end: 100, value: 4 },
      { start: 10, end: 20, value: 9 },
    ]);
    assert.deepEqual(violations, []);
  });

  it('compares against the maximum of all strictly-earlier reads, not just the last one', () => {
    const violations = analyse([
      { start: 0, end: 10, value: 9 },
      { start: 11, end: 20, value: 9 },
      // Overlaps nothing; must be >= 9 because both earlier reads finished first.
      { start: 30, end: 40, value: 8 },
    ]);
    assert.equal(violations.length, 1);
    assert.equal(violations[0]?.previousMax, 9);
  });

  it('treats a read starting exactly when another ends as strictly after it', () => {
    const violations = analyse([
      { start: 0, end: 10, value: 5 },
      { start: 10, end: 20, value: 4 },
    ]);
    assert.equal(violations.length, 1, 'end <= start means the reads do not overlap');
  });

  it('is tolerant of a long-running read that spans many others', () => {
    // A single 1-second read overlapping a burst of fast ones. None of the fast
    // reads precede it, so nothing here is a violation whatever it returns.
    const reads = [{ start: 0, end: 1000, value: 1 }];
    for (let i = 0; i < 20; i++) reads.push({ start: 100 + i * 10, end: 105 + i * 10, value: 100 + i });
    assert.deepEqual(analyse(reads), []);
  });

  it('still catches a violation on the far side of a long-running read', () => {
    const violations = analyse([
      { start: 0, end: 50, value: 42 },
      { start: 10, end: 1000, value: 5 }, // concurrent with the first: legal
      { start: 1100, end: 1150, value: 7 }, // strictly after both: must be >= 42
    ]);
    assert.equal(violations.length, 1);
    assert.equal(violations[0]?.observed, 7);
    assert.equal(violations[0]?.previousMax, 42);
  });
});
