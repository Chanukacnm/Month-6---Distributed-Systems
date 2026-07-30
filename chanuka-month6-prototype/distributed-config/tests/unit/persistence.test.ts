import assert from 'node:assert/strict';
import { appendFile, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, describe, it } from 'node:test';
// `describe` is used for the nested serialisation suite below.
import { Storage } from '../../node/src/storage/persistence.ts';
import { DegradationMonitor } from '../../node/src/resilience/degradation.ts';
import { createMetrics } from '../../node/src/observability/metrics.ts';
import { nullLogger } from '../../node/src/observability/logger.ts';
import { FaultInjector } from '../../node/src/replication/faults.ts';
import type { LogEntry } from '../../node/src/consensus/types.ts';

const dirs: string[] = [];

async function tempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), 'dc-store-'));
  dirs.push(dir);
  return dir;
}

after(async () => {
  for (const dir of dirs) await rm(dir, { recursive: true, force: true });
});

const entry = (index: number, term = 1): LogEntry => ({
  index,
  term,
  command: { op: 'set', key: `k${index}`, value: `v${index}` },
});

describe('Storage', () => {
  it('starts from a clean slate when the data directory is empty', async () => {
    const storage = new Storage({ dataDir: await tempDir(), fsync: false });
    const loaded = await storage.load();
    assert.deepEqual(loaded.meta, { currentTerm: 0, votedFor: null });
    assert.deepEqual(loaded.entries, []);
    assert.equal(loaded.snapshot, null);
    await storage.close();
  });

  it('persists term and vote across a restart', async () => {
    const dir = await tempDir();
    const first = new Storage({ dataDir: dir, fsync: false });
    await first.load();
    await first.saveMeta({ currentTerm: 9, votedFor: 'node-2' });
    await first.close();

    const second = new Storage({ dataDir: dir, fsync: false });
    const loaded = await second.load();
    assert.deepEqual(loaded.meta, { currentTerm: 9, votedFor: 'node-2' });
    await second.close();
  });

  it('persists log entries in order across a restart', async () => {
    const dir = await tempDir();
    const first = new Storage({ dataDir: dir, fsync: false });
    await first.load();
    await first.appendEntries([entry(1), entry(2)]);
    await first.appendEntries([entry(3)]);
    await first.close();

    const second = new Storage({ dataDir: dir, fsync: false });
    const loaded = await second.load();
    assert.deepEqual(
      loaded.entries.map((e) => e.index),
      [1, 2, 3],
    );
    await second.close();
  });

  it('coalesces concurrent appends into one durable batch', async () => {
    const storage = new Storage({ dataDir: await tempDir(), fsync: false });
    await storage.load();
    await Promise.all([
      storage.appendEntries([entry(1)]),
      storage.appendEntries([entry(2)]),
      storage.appendEntries([entry(3)]),
    ]);
    assert.ok(storage.logSizeBytes() > 0);
    await storage.close();
  });

  it('discards a torn final record left by a crash mid-append', async () => {
    const dir = await tempDir();
    const first = new Storage({ dataDir: dir, fsync: false });
    await first.load();
    await first.appendEntries([entry(1), entry(2)]);
    await first.close();
    // Simulate a process killed while writing the third entry.
    await appendFile(join(dir, 'log.jsonl'), '{"index":3,"term":1,"comm');

    const second = new Storage({ dataDir: dir, fsync: false });
    const loaded = await second.load();
    assert.deepEqual(
      loaded.entries.map((e) => e.index),
      [1, 2],
      'the unacknowledged partial entry must be dropped',
    );
    await second.close();

    // The repaired file must not still contain the torn bytes.
    const repaired = await readFile(join(dir, 'log.jsonl'), 'utf8');
    assert.equal(repaired.trim().split('\n').length, 2);
  });

  it('repairs corruption before the final record by truncating there', async () => {
    const dir = await tempDir();
    await writeFile(
      join(dir, 'log.jsonl'),
      [
        JSON.stringify(entry(1)),
        'not-json',
        JSON.stringify(entry(3)),
        '',
      ].join('\n'),
    );
    const storage = new Storage({ dataDir: dir, fsync: false });
    const loaded = await storage.load();
    assert.deepEqual(
      loaded.entries.map((e) => e.index),
      [1],
      'entries after unreadable data cannot be trusted and are discarded',
    );
    assert.equal(loaded.repairs.length, 1);
    assert.match(loaded.repairs[0] as string, /unreadable record/);
    await storage.close();
  });

  it('repairs a gap in the log by truncating at the discontinuity', async () => {
    const dir = await tempDir();
    // index 3 is missing: exactly the corruption a rewrite racing an append
    // used to produce, which made the node refuse to start.
    await writeFile(
      join(dir, 'log.jsonl'),
      [entry(1), entry(2), entry(4), entry(5)].map((e) => JSON.stringify(e)).join('\n') + '\n',
    );
    const storage = new Storage({ dataDir: dir, fsync: false });
    const loaded = await storage.load();
    assert.deepEqual(
      loaded.entries.map((e) => e.index),
      [1, 2],
      'the contiguous prefix is kept; the leader back-fills the rest',
    );
    assert.equal(loaded.repairs.length, 1);
    assert.match(loaded.repairs[0] as string, /expected index 3, found 4/);
    await storage.close();

    // And the repair is persisted, so a second start is clean.
    const reopened = new Storage({ dataDir: dir, fsync: false });
    const again = await reopened.load();
    assert.deepEqual(
      again.entries.map((e) => e.index),
      [1, 2],
    );
    assert.deepEqual(again.repairs, []);
    await reopened.close();
  });

  it('repairs a duplicated index', async () => {
    const dir = await tempDir();
    await writeFile(
      join(dir, 'log.jsonl'),
      [entry(1), entry(2), entry(2), entry(3)].map((e) => JSON.stringify(e)).join('\n') + '\n',
    );
    const storage = new Storage({ dataDir: dir, fsync: false });
    const loaded = await storage.load();
    assert.deepEqual(
      loaded.entries.map((e) => e.index),
      [1, 2],
    );
    assert.match(loaded.repairs[0] as string, /expected index 3, found 2/);
    await storage.close();
  });

  describe('rewrite / append serialisation', () => {
    // Regression test for the bug chaos experiment 5 found: a compaction rewrote
    // the log file while an append was still queued, and the node came back with
    // a gap in its log.
    it('keeps the log contiguous when a rewrite is issued concurrently with appends', async () => {
      const dir = await tempDir();
      const storage = new Storage({ dataDir: dir, fsync: false });
      await storage.load();

      await storage.appendEntries([entry(1), entry(2), entry(3)]);

      // Interleave, in the order the Raft node would: entries are appended to
      // the in-memory log synchronously, so a rewrite requested in the middle
      // must still produce a contiguous file.
      const inMemory = [entry(1), entry(2), entry(3), entry(4), entry(5), entry(6)];
      await Promise.all([
        storage.appendEntries([entry(4)]),
        storage.rewriteLog(() => inMemory.slice(0, 5)),
        storage.appendEntries([entry(5)]),
        storage.appendEntries([entry(6)]),
      ]);
      await storage.close();

      const reopened = new Storage({ dataDir: dir, fsync: false });
      const loaded = await reopened.load();
      assert.deepEqual(loaded.repairs, [], 'no repair should be needed');
      assert.deepEqual(
        loaded.entries.map((e) => e.index),
        [1, 2, 3, 4, 5, 6],
        'every entry present exactly once, in order',
      );
      await reopened.close();
    });

    it('a rewrite that shortens the log lets later appends continue from the new end', async () => {
      const dir = await tempDir();
      const storage = new Storage({ dataDir: dir, fsync: false });
      await storage.load();
      await storage.appendEntries([entry(1), entry(2), entry(3), entry(4)]);

      // Follower truncation: drop 3 and 4, then accept the leader's 3.
      await storage.rewriteLog([entry(1), entry(2)]);
      await storage.appendEntries([entry(3, 2)]);
      await storage.close();

      const reopened = new Storage({ dataDir: dir, fsync: false });
      const loaded = await reopened.load();
      assert.deepEqual(
        loaded.entries.map((e) => e.index),
        [1, 2, 3],
      );
      assert.equal(loaded.entries[2]?.term, 2, 'the replacement entry, not the truncated one');
      await reopened.close();
    });
  });

  it('rewriteLog replaces the file so truncated entries do not come back', async () => {
    const dir = await tempDir();
    const first = new Storage({ dataDir: dir, fsync: false });
    await first.load();
    await first.appendEntries([entry(1), entry(2), entry(3)]);
    await first.rewriteLog([entry(1), entry(2)]);
    await first.close();

    const second = new Storage({ dataDir: dir, fsync: false });
    const loaded = await second.load();
    assert.deepEqual(
      loaded.entries.map((e) => e.index),
      [1, 2],
    );
    await second.close();
  });

  it('persists snapshots and reloads them', async () => {
    const dir = await tempDir();
    const first = new Storage({ dataDir: dir, fsync: false });
    await first.load();
    await first.saveSnapshot({ lastIncludedIndex: 5, lastIncludedTerm: 2, state: { records: [] }, createdAt: 1 });
    await first.close();

    const second = new Storage({ dataDir: dir, fsync: false });
    const loaded = await second.load();
    assert.equal(loaded.snapshot?.lastIncludedIndex, 5);
    assert.equal(loaded.snapshot?.lastIncludedTerm, 2);
    await second.close();
  });

  it('rejects appends after close instead of losing them silently', async () => {
    const storage = new Storage({ dataDir: await tempDir(), fsync: false });
    await storage.load();
    await storage.close();
    await assert.rejects(storage.appendEntries([entry(1)]), /storage is closed/);
  });
});

describe('FaultInjector', () => {
  it('is inert until a fault is injected', () => {
    const faults = new FaultInjector();
    assert.equal(faults.active(), false);
    assert.equal(faults.isBlockedOutbound('node-2'), false);
  });

  it('blocks the requested direction only', () => {
    const faults = new FaultInjector();
    faults.partition({ peers: ['node-3'], direction: 'outbound' });
    assert.equal(faults.isBlockedOutbound('node-3'), true);
    assert.equal(faults.isBlockedInbound('node-3'), false);
    assert.equal(faults.isBlockedOutbound('node-2'), false);
  });

  it('blocks both directions for a symmetric partition', () => {
    const faults = new FaultInjector();
    faults.partition({ peers: ['node-3'], direction: 'both' });
    assert.equal(faults.isBlockedOutbound('node-3'), true);
    assert.equal(faults.isBlockedInbound('node-3'), true);
  });

  it('heals selectively and completely', () => {
    const faults = new FaultInjector();
    faults.partition({ peers: ['node-2', 'node-3'], direction: 'both' });
    faults.heal(['node-2']);
    assert.equal(faults.isBlockedOutbound('node-2'), false);
    assert.equal(faults.isBlockedOutbound('node-3'), true);
    faults.heal();
    assert.equal(faults.active(), false);
  });

  it('freezing blocks every peer regardless of the partition list', () => {
    const faults = new FaultInjector();
    faults.setFrozen(true);
    assert.equal(faults.isBlockedOutbound('anyone'), true);
    assert.equal(faults.isBlockedInbound('anyone'), true);
  });

  it('drops packets at the configured rate using the injected RNG', () => {
    const faults = new FaultInjector(() => 0.4);
    faults.setDropRate(0.5);
    assert.equal(faults.shouldDrop(), true);
    faults.setDropRate(0.3);
    assert.equal(faults.shouldDrop(), false);
  });

  it('clamps the drop rate into [0, 1]', () => {
    const faults = new FaultInjector(() => 0.99);
    faults.setDropRate(5);
    assert.equal(faults.state().dropRate, 1);
    faults.setDropRate(-1);
    assert.equal(faults.state().dropRate, 0);
  });
});

describe('DegradationMonitor', () => {
  const build = (thresholds: { degraded: number; critical: number }) =>
    new DegradationMonitor({
      metrics: createMetrics('node-1'),
      logger: nullLogger,
      nodeId: 'node-1',
      degradedThreshold: thresholds.degraded,
      criticalThreshold: thresholds.critical,
    });

  it('reports normal operation when memory is plentiful', () => {
    const monitor = build({ degraded: 0.999, critical: 0.9999 });
    assert.equal(monitor.sample(), 'normal');
    assert.equal(monitor.writesAllowed(), true);
    assert.equal(monitor.scansAllowed(), true);
  });

  it('sheds writes but keeps serving reads when degraded', () => {
    const monitor = build({ degraded: 0, critical: 0.9999 });
    assert.equal(monitor.sample(), 'degraded');
    assert.equal(monitor.writesAllowed(), false);
    assert.equal(monitor.scansAllowed(), true, 'reads stay available so the node remains useful');
  });

  it('also refuses scans at critical pressure', () => {
    const monitor = build({ degraded: 0, critical: 0 });
    assert.equal(monitor.sample(), 'critical');
    assert.equal(monitor.writesAllowed(), false);
    assert.equal(monitor.scansAllowed(), false);
  });

  it('runs the compaction hook once per entry into degradation', () => {
    let calls = 0;
    const monitor = new DegradationMonitor({
      metrics: createMetrics('node-2'),
      logger: nullLogger,
      nodeId: 'node-2',
      degradedThreshold: 0,
      criticalThreshold: 0.9999,
      onDegraded: () => calls++,
    });
    monitor.sample();
    monitor.sample();
    assert.equal(calls, 1);
  });
});
