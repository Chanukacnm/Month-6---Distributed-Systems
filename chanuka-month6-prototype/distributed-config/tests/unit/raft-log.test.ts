import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { RaftLog } from '../../node/src/consensus/log.ts';
import type { LogEntry } from '../../node/src/consensus/types.ts';

const entry = (index: number, term: number, value = `v${index}`): LogEntry => ({
  index,
  term,
  command: { op: 'set', key: `k${index}`, value },
});

describe('RaftLog', () => {
  it('starts empty with index and term zero', () => {
    const log = new RaftLog();
    assert.equal(log.lastIndex, 0);
    assert.equal(log.lastTerm, 0);
    assert.equal(log.termAt(0), 0);
    assert.equal(log.termAt(1), null);
  });

  it('appends contiguous entries and rejects gaps', () => {
    const log = new RaftLog();
    log.append([entry(1, 1), entry(2, 1)]);
    assert.equal(log.lastIndex, 2);
    assert.throws(() => log.append([entry(4, 1)]), /append out of order/);
  });

  it('reads entries and terms by global index', () => {
    const log = RaftLog.from([entry(1, 1), entry(2, 2), entry(3, 2)]);
    assert.equal(log.entryAt(2)?.term, 2);
    assert.equal(log.termAt(3), 2);
    assert.equal(log.termAt(9), null);
    assert.deepEqual(
      log.slice(2, 10).map((e) => e.index),
      [2, 3],
    );
    assert.deepEqual(log.slice(9, 10), []);
  });

  it('rejects non-contiguous construction', () => {
    assert.throws(() => RaftLog.from([entry(1, 1), entry(3, 1)]), /not contiguous/);
  });

  describe('election restriction (§5.4.1)', () => {
    const log = RaftLog.from([entry(1, 1), entry(2, 2)]);

    it('accepts a candidate with a higher last term even with a shorter log', () => {
      assert.equal(log.isUpToDateAgainst(3, 1), true);
    });

    it('accepts an equal-term candidate whose log is at least as long', () => {
      assert.equal(log.isUpToDateAgainst(2, 2), true);
      assert.equal(log.isUpToDateAgainst(2, 5), true);
    });

    it('rejects an equal-term candidate with a shorter log', () => {
      assert.equal(log.isUpToDateAgainst(2, 1), false);
    });

    it('rejects a candidate with a lower last term even with a longer log', () => {
      assert.equal(log.isUpToDateAgainst(1, 99), false);
    });
  });

  describe('mergeFromLeader (§5.3)', () => {
    it('appends when the log is a strict prefix', () => {
      const log = RaftLog.from([entry(1, 1)]);
      const result = log.mergeFromLeader([entry(2, 1), entry(3, 1)]);
      assert.equal(result.truncated, false);
      assert.equal(result.appended.length, 2);
      assert.equal(log.lastIndex, 3);
    });

    it('is idempotent for entries it already holds', () => {
      const log = RaftLog.from([entry(1, 1), entry(2, 1)]);
      const result = log.mergeFromLeader([entry(1, 1), entry(2, 1)]);
      assert.equal(result.appended.length, 0);
      assert.equal(result.truncated, false);
      assert.equal(log.lastIndex, 2);
    });

    it('truncates conflicting suffixes and adopts the leader entries', () => {
      const log = RaftLog.from([entry(1, 1), entry(2, 1), entry(3, 1)]);
      const result = log.mergeFromLeader([entry(2, 1), entry(3, 2, 'leader'), entry(4, 2)]);
      assert.equal(result.truncated, true);
      assert.equal(log.lastIndex, 4);
      assert.equal(log.termAt(3), 2);
      const third = log.entryAt(3);
      assert.ok(third && third.command.op === 'set' && third.command.value === 'leader');
    });

    it('keeps the log contiguous after a truncating merge', () => {
      const log = RaftLog.from([entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1)]);
      log.mergeFromLeader([entry(2, 1), entry(3, 3)]);
      const indices = log.all().map((e) => e.index);
      assert.deepEqual(indices, [1, 2, 3]);
    });
  });

  it('truncateFrom removes the suffix and reports the count', () => {
    const log = RaftLog.from([entry(1, 1), entry(2, 1), entry(3, 1)]);
    assert.equal(log.truncateFrom(2), 2);
    assert.equal(log.lastIndex, 1);
    assert.equal(log.truncateFrom(9), 0);
  });

  describe('compaction', () => {
    it('drops compacted entries but keeps the boundary term answerable', () => {
      const log = RaftLog.from([entry(1, 1), entry(2, 1), entry(3, 2)]);
      log.compactTo(2, 1);
      assert.equal(log.snapshotIndex, 2);
      assert.equal(log.termAt(2), 1);
      assert.equal(log.termAt(1), null);
      assert.equal(log.entryAt(1), null);
      assert.equal(log.lastIndex, 3);
      assert.equal(log.firstIndex, 3);
      assert.deepEqual(log.slice(1, 10), []);
    });

    it('refuses to compact past the end of the log', () => {
      const log = RaftLog.from([entry(1, 1)]);
      assert.throws(() => log.compactTo(5, 1), /cannot compact past the end/);
    });

    it('appends correctly after compaction', () => {
      const log = RaftLog.from([entry(1, 1), entry(2, 1)]);
      log.compactTo(2, 1);
      log.append([entry(3, 2)]);
      assert.equal(log.lastIndex, 3);
      assert.equal(log.lastTerm, 2);
    });

    it('resetToSnapshot rebases an arbitrarily divergent log', () => {
      const log = RaftLog.from([entry(1, 1), entry(2, 1)]);
      log.resetToSnapshot(10, 4);
      assert.equal(log.lastIndex, 10);
      assert.equal(log.lastTerm, 4);
      assert.equal(log.length, 0);
      assert.equal(log.termAt(10), 4);
    });
  });

  it('firstIndexOfTerm finds the start of a term for fast back-off', () => {
    const log = RaftLog.from([entry(1, 1), entry(2, 2), entry(3, 2), entry(4, 2), entry(5, 3)]);
    assert.equal(log.firstIndexOfTerm(4), 2);
    assert.equal(log.firstIndexOfTerm(5), 5);
    assert.equal(log.firstIndexOfTerm(1), 1);
  });
});
