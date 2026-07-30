import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Registry, createMetrics } from '../../node/src/observability/metrics.ts';
import { createLogger } from '../../node/src/observability/logger.ts';

describe('metrics registry', () => {
  it('exposes counters in the Prometheus text format', () => {
    const registry = new Registry();
    const counter = registry.counter('requests_total', 'Total requests', ['route']);
    counter.inc({ route: '/config' });
    counter.inc({ route: '/config' }, 4);
    const output = registry.expose();
    assert.match(output, /# HELP requests_total Total requests/);
    assert.match(output, /# TYPE requests_total counter/);
    assert.match(output, /requests_total\{route="\/config"\} 5/);
    assert.equal(counter.get({ route: '/config' }), 5);
  });

  it('refuses to decrement a counter', () => {
    const registry = new Registry();
    const counter = registry.counter('c_total', 'help');
    assert.throws(() => counter.inc({}, -1), /cannot decrease/);
  });

  it('rejects labels that were not declared', () => {
    const registry = new Registry();
    const gauge = registry.gauge('g', 'help', ['node']);
    assert.throws(() => gauge.set(1, { peer: 'x' }), /unexpected label "peer"/);
  });

  it('rejects duplicate metric registration', () => {
    const registry = new Registry();
    registry.gauge('dup', 'help');
    assert.throws(() => registry.gauge('dup', 'help'), /already registered/);
  });

  it('exposes histograms with cumulative buckets, sum and count', () => {
    const registry = new Registry();
    const histogram = registry.histogram('latency_seconds', 'Latency', [0.01, 0.1, 1], ['route']);
    histogram.observe(0.005, { route: '/a' });
    histogram.observe(0.05, { route: '/a' });
    histogram.observe(5, { route: '/a' });
    const output = registry.expose();
    assert.match(output, /latency_seconds_bucket\{le="0\.01",route="\/a"\} 1/);
    assert.match(output, /latency_seconds_bucket\{le="0\.1",route="\/a"\} 2/);
    assert.match(output, /latency_seconds_bucket\{le="1",route="\/a"\} 2/);
    assert.match(output, /latency_seconds_bucket\{le="\+Inf",route="\/a"\} 3/);
    assert.match(output, /latency_seconds_count\{route="\/a"\} 3/);
    const snapshot = histogram.snapshot({ route: '/a' });
    assert.equal(snapshot.count, 3);
    assert.equal(Number(snapshot.sum.toFixed(3)), 5.055);
  });

  it('escapes label values so exposition stays parseable', () => {
    const registry = new Registry();
    const counter = registry.counter('esc_total', 'help', ['msg']);
    counter.inc({ msg: 'a"b\\c' });
    assert.match(registry.expose(), /esc_total\{msg="a\\"b\\\\c"\} 1/);
  });

  it('omits collectors that have no samples', () => {
    const registry = new Registry();
    registry.counter('never_used_total', 'help');
    assert.equal(registry.expose(), '');
  });

  it('runs collect hooks before exposition and survives a broken hook', () => {
    const registry = new Registry();
    const gauge = registry.gauge('pulled', 'help');
    let calls = 0;
    registry.onCollect(() => {
      calls++;
      gauge.set(calls);
    });
    registry.onCollect(() => {
      throw new Error('broken collector');
    });
    assert.match(registry.expose(), /pulled 1/);
    assert.match(registry.expose(), /pulled 2/);
  });

  it('registers every consensus metric the runbook alerts on', () => {
    const metrics = createMetrics('node-1');
    metrics.leaderElections.inc({ node: 'node-1', result: 'won' });
    metrics.replicationLagEntries.set(3, { node: 'node-1', peer: 'node-2' });
    metrics.breakerState.set(2, { node: 'node-1', peer: 'node-2' });
    metrics.currentTerm.set(7, { node: 'node-1' });
    const output = metrics.registry.expose();
    for (const name of [
      'raft_leader_elections_total',
      'raft_replication_lag_entries',
      'raft_current_term',
      'circuit_breaker_state',
      'process_resident_memory_bytes',
    ]) {
      assert.match(output, new RegExp(name), `expected ${name} in exposition`);
    }
  });
});

describe('logger', () => {
  it('emits one JSON object per line with bindings and context merged in', () => {
    const lines: string[] = [];
    const logger = createLogger({
      level: 'debug',
      bindings: { node_id: 'node-1' },
      sink: (line) => lines.push(line),
      clock: () => 0,
    });
    logger.setContextProvider(() => ({ term: 4, role: 'leader' }));
    logger.info('hello', { key: 'a' });
    const record = JSON.parse(lines[0] as string) as Record<string, unknown>;
    assert.equal(record.msg, 'hello');
    assert.equal(record.level, 'info');
    assert.equal(record.node_id, 'node-1');
    assert.equal(record.term, 4);
    assert.equal(record.role, 'leader');
    assert.equal(record.key, 'a');
    assert.equal(record.ts, '1970-01-01T00:00:00.000Z');
  });

  it('filters records below the configured level', () => {
    const lines: string[] = [];
    const logger = createLogger({ level: 'warn', sink: (line) => lines.push(line) });
    logger.debug('dropped');
    logger.info('dropped');
    logger.warn('kept');
    logger.error('kept');
    assert.equal(lines.length, 2);
  });

  it('serialises Error objects instead of emitting {}', () => {
    const lines: string[] = [];
    const logger = createLogger({ level: 'info', sink: (line) => lines.push(line) });
    logger.error('failed', { err: new Error('boom') });
    const record = JSON.parse(lines[0] as string) as { err: { message: string; name: string } };
    assert.equal(record.err.message, 'boom');
    assert.equal(record.err.name, 'Error');
  });

  it('child loggers inherit bindings and the context provider', () => {
    const lines: string[] = [];
    const logger = createLogger({ level: 'info', bindings: { a: 1 }, sink: (line) => lines.push(line) });
    logger.setContextProvider(() => ({ ctx: true }));
    logger.child({ b: 2 }).info('msg');
    const record = JSON.parse(lines[0] as string) as Record<string, unknown>;
    assert.equal(record.a, 1);
    assert.equal(record.b, 2);
    assert.equal(record.ctx, true);
  });
});
