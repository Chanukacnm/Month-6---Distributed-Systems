import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Router } from '../../node/src/api/router.ts';
import { ConfigService, ValidationError, parseConsistency } from '../../node/src/api/service.ts';

const noop = (): void => {};

describe('Router', () => {
  const router = new Router()
    .get('/status', noop)
    .get('/config', noop)
    .get('/config/*key', noop)
    .put('/config/*key', noop)
    .post('/admin/stepdown', noop)
    .get('/nodes/:id/log', noop);

  it('matches static paths', () => {
    assert.equal(router.match('GET', '/status')?.route.template, '/status');
  });

  it('captures named parameters', () => {
    const matched = router.match('GET', '/nodes/node-2/log');
    assert.equal(matched?.params.id, 'node-2');
  });

  it('captures hierarchical keys with a trailing wildcard', () => {
    assert.equal(router.match('GET', '/config/app/feature/flag')?.params.key, 'app/feature/flag');
    assert.equal(router.match('GET', '/config/simple')?.params.key, 'simple');
  });

  it('keeps the list route distinct from the wildcard key route', () => {
    assert.equal(router.match('GET', '/config')?.route.template, '/config');
    assert.equal(router.match('GET', '/config/x')?.route.template, '/config/*key');
  });

  it('decodes percent-encoded segments', () => {
    assert.equal(router.match('GET', '/config/a%2Fb')?.params.key, 'a/b');
  });

  it('does not match a different method', () => {
    assert.equal(router.match('DELETE', '/config/x'), null);
    assert.equal(router.pathExists('/config/x'), true);
  });

  it('reports unknown paths as non-existent', () => {
    assert.equal(router.match('GET', '/nope'), null);
    assert.equal(router.pathExists('/nope'), false);
  });

  it('uses the template, not the concrete path, as the metric label', () => {
    assert.equal(router.match('PUT', '/config/db/password')?.route.template, '/config/*key');
  });
});

describe('key and value validation', () => {
  it('accepts hierarchical alphanumeric keys', () => {
    for (const key of ['a', 'app/feature', 'a.b-c_d/e', 'A1/B2']) {
      assert.doesNotThrow(() => ConfigService.validateKey(key));
    }
  });

  it('rejects keys that would break routing or storage invariants', () => {
    for (const key of ['', '/leading', 'trailing/', 'a//b', '-starts-with-dash', 'has space', 'has?query', 'a'.repeat(300)]) {
      assert.throws(() => ConfigService.validateKey(key), ValidationError, `expected "${key}" to be rejected`);
    }
  });

  it('requires the value to be a string', () => {
    assert.throws(() => ConfigService.validateValue(42), /must be \{"value"/);
    assert.throws(() => ConfigService.validateValue(undefined), ValidationError);
    assert.equal(ConfigService.validateValue('ok'), 'ok');
  });

  it('enforces the maximum value size', () => {
    assert.doesNotThrow(() => ConfigService.validateValue('x'.repeat(64 * 1024)));
    assert.throws(() => ConfigService.validateValue('x'.repeat(64 * 1024 + 1)), /at most 65536 bytes/);
  });
});

describe('parseConsistency', () => {
  it('defaults to linearizable', () => {
    assert.equal(parseConsistency(null), 'linearizable');
    assert.equal(parseConsistency(''), 'linearizable');
    assert.equal(parseConsistency('strong'), 'linearizable');
  });

  it('accepts stale aliases', () => {
    assert.equal(parseConsistency('stale'), 'stale');
    assert.equal(parseConsistency('local'), 'stale');
    assert.equal(parseConsistency('eventual'), 'stale');
  });

  it('rejects anything else instead of silently downgrading', () => {
    assert.throws(() => parseConsistency('maybe'), ValidationError);
  });
});
