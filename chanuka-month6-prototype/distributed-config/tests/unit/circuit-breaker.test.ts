import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { CircuitBreaker, CircuitOpenError } from '../../node/src/replication/circuit-breaker.ts';

/** Deterministic clock so state transitions are asserted, not slept through. */
function fakeClock(): { now: () => number; advance: (ms: number) => void } {
  let time = 1_000;
  return { now: () => time, advance: (ms: number) => (time += ms) };
}

const options = (clock: () => number) => ({
  failureThreshold: 3,
  openMs: 500,
  halfOpenSuccesses: 2,
  clock,
});

describe('CircuitBreaker', () => {
  it('stays closed while calls succeed', async () => {
    const clock = fakeClock();
    const breaker = new CircuitBreaker(options(clock.now));
    for (let i = 0; i < 10; i++) {
      assert.equal(await breaker.execute(async () => 'ok'), 'ok');
    }
    assert.equal(breaker.currentState(), 'closed');
  });

  it('opens only after the configured number of consecutive failures', async () => {
    const clock = fakeClock();
    const breaker = new CircuitBreaker(options(clock.now));
    for (let i = 0; i < 2; i++) {
      await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    }
    assert.equal(breaker.currentState(), 'closed');
    await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    assert.equal(breaker.currentState(), 'open');
  });

  it('resets the failure streak on any success', async () => {
    const clock = fakeClock();
    const breaker = new CircuitBreaker(options(clock.now));
    await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    await breaker.execute(async () => 'ok');
    await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    assert.equal(breaker.currentState(), 'closed');
  });

  it('short-circuits without invoking the call while open', async () => {
    const clock = fakeClock();
    const breaker = new CircuitBreaker(options(clock.now));
    for (let i = 0; i < 3; i++) {
      await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    }
    let invoked = false;
    await assert.rejects(
      breaker.execute(async () => {
        invoked = true;
        return 'ok';
      }),
      (err: unknown) => err instanceof CircuitOpenError,
    );
    assert.equal(invoked, false, 'the wrapped call must not run while the breaker is open');
    assert.equal(breaker.stats().shortCircuits, 1);
  });

  it('reports the remaining open window', async () => {
    const clock = fakeClock();
    const breaker = new CircuitBreaker(options(clock.now));
    for (let i = 0; i < 3; i++) {
      await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    }
    assert.equal(breaker.retryAfterMs(), 500);
    clock.advance(200);
    assert.equal(breaker.retryAfterMs(), 300);
  });

  it('half-opens after openMs and closes after enough probes succeed', async () => {
    const clock = fakeClock();
    const breaker = new CircuitBreaker(options(clock.now));
    for (let i = 0; i < 3; i++) {
      await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    }
    clock.advance(500);
    assert.equal(breaker.currentState(), 'half-open');
    await breaker.execute(async () => 'ok');
    assert.equal(breaker.currentState(), 'half-open', 'one success is not enough with halfOpenSuccesses=2');
    await breaker.execute(async () => 'ok');
    assert.equal(breaker.currentState(), 'closed');
  });

  it('re-opens immediately if a half-open probe fails', async () => {
    const clock = fakeClock();
    const breaker = new CircuitBreaker(options(clock.now));
    for (let i = 0; i < 3; i++) {
      await assert.rejects(breaker.execute(async () => Promise.reject(new Error('boom'))));
    }
    clock.advance(500);
    await assert.rejects(breaker.execute(async () => Promise.reject(new Error('still down'))));
    assert.equal(breaker.currentState(), 'open');
    assert.equal(breaker.stats().trips, 2);
  });

  it('allows only one half-open probe at a time', () => {
    const clock = fakeClock();
    const breaker = new CircuitBreaker(options(clock.now));
    for (let i = 0; i < 3; i++) breaker.recordFailure();
    clock.advance(500);
    assert.equal(breaker.tryAcquire(), true, 'first probe is admitted');
    assert.equal(breaker.tryAcquire(), false, 'a second concurrent probe is refused');
  });
});
