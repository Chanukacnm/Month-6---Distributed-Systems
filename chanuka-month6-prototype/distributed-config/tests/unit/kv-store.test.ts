import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { KeyValueStore } from '../../node/src/storage/kv.ts';
import type { Command, LogEntry } from '../../node/src/consensus/types.ts';

let index = 0;
const at = (command: Command, term = 1, forcedIndex?: number): LogEntry => ({
  index: forcedIndex ?? ++index,
  term,
  command,
  proposedAt: 1_700_000_000_000,
});

describe('KeyValueStore', () => {
  it('applies sets with monotonically increasing per-key versions', () => {
    index = 0;
    const store = new KeyValueStore();
    const first = store.apply(at({ op: 'set', key: 'a', value: '1' }));
    const second = store.apply(at({ op: 'set', key: 'a', value: '2' }));
    assert.ok(first.op === 'set' && first.record.version === 1);
    assert.ok(second.op === 'set' && second.record.version === 2);
    assert.equal(store.get('a')?.value, '2');
    assert.equal(store.lastApplied, 2);
  });

  it('tracks the Raft index that produced each value', () => {
    index = 0;
    const store = new KeyValueStore();
    store.apply(at({ op: 'set', key: 'a', value: '1' }));
    store.apply(at({ op: 'noop' }));
    store.apply(at({ op: 'set', key: 'b', value: '2' }));
    assert.equal(store.get('a')?.raftIndex, 1);
    assert.equal(store.get('b')?.raftIndex, 3);
  });

  it('ignores entries at or below lastApplied so replay cannot double-apply', () => {
    index = 0;
    const store = new KeyValueStore();
    const entry = at({ op: 'set', key: 'a', value: '1' });
    store.apply(entry);
    store.apply(entry);
    store.apply(entry);
    assert.equal(store.get('a')?.version, 1);
    assert.equal(store.lastApplied, 1);
  });

  it('reports whether a delete removed anything', () => {
    index = 0;
    const store = new KeyValueStore();
    store.apply(at({ op: 'set', key: 'a', value: '1' }));
    const hit = store.apply(at({ op: 'delete', key: 'a' }));
    const miss = store.apply(at({ op: 'delete', key: 'a' }));
    assert.ok(hit.op === 'delete' && hit.deleted === true);
    assert.ok(miss.op === 'delete' && miss.deleted === false);
    assert.equal(store.get('a'), undefined);
    assert.equal(store.size(), 0);
  });

  it('never lets a version go backwards after delete and recreate', () => {
    index = 0;
    const store = new KeyValueStore();
    store.apply(at({ op: 'set', key: 'a', value: '1' }));
    store.apply(at({ op: 'set', key: 'a', value: '2' }));
    store.apply(at({ op: 'delete', key: 'a' }));
    const recreated = store.apply(at({ op: 'set', key: 'a', value: '3' }));
    assert.ok(recreated.op === 'set');
    assert.equal(recreated.record.version, 3);
  });

  it('lists keys in sorted order and supports prefix filtering', () => {
    index = 0;
    const store = new KeyValueStore();
    for (const key of ['app/b', 'app/a', 'db/a']) {
      store.apply(at({ op: 'set', key, value: 'x' }));
    }
    assert.deepEqual(
      store.list().map((r) => r.key),
      ['app/a', 'app/b', 'db/a'],
    );
    assert.deepEqual(
      store.list('app/').map((r) => r.key),
      ['app/a', 'app/b'],
    );
  });

  it('round-trips through snapshot and restore', () => {
    index = 0;
    const store = new KeyValueStore();
    store.apply(at({ op: 'set', key: 'a', value: '1' }));
    store.apply(at({ op: 'set', key: 'b', value: '2' }));
    store.apply(at({ op: 'delete', key: 'b' }));
    const snapshot = store.snapshot();

    const restored = new KeyValueStore();
    restored.restore(snapshot);
    assert.equal(restored.lastApplied, store.lastApplied);
    assert.equal(restored.digest(), store.digest());

    // Tombstone versions survive, so a recreate still moves forward.
    const recreated = restored.apply(at({ op: 'set', key: 'b', value: '3' }, 1, 10));
    assert.ok(recreated.op === 'set' && recreated.record.version === 2);
  });

  it('produces identical digests for identical applied histories', () => {
    const historyA = new KeyValueStore();
    const historyB = new KeyValueStore();
    const commands: Command[] = [
      { op: 'set', key: 'a', value: '1' },
      { op: 'noop' },
      { op: 'set', key: 'b', value: '2' },
      { op: 'delete', key: 'a' },
    ];
    commands.forEach((command, i) => {
      historyA.apply({ index: i + 1, term: 1, command });
      historyB.apply({ index: i + 1, term: 1, command });
    });
    assert.equal(historyA.digest(), historyB.digest());

    historyB.apply({ index: 5, term: 1, command: { op: 'set', key: 'c', value: '3' } });
    assert.notEqual(historyA.digest(), historyB.digest());
  });
});
