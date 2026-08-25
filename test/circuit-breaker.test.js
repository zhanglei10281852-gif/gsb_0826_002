'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { CircuitBreaker, STATE } = require('../src/circuit-breaker');

function fakeClock(start = 0) {
  let t = start;
  const now = () => t;
  now.advance = (ms) => (t += ms);
  return now;
}

test('breaker opens after consecutive failures reach threshold', () => {
  const now = fakeClock();
  const b = new CircuitBreaker({ failureThreshold: 3, cooldownMs: 1000 }, now);
  for (let i = 0; i < 2; i++) {
    assert.strictEqual(b.tryAcquire().allowed, true);
    b.onFailure({});
  }
  assert.strictEqual(b.state, STATE.CLOSED);
  assert.strictEqual(b.tryAcquire().allowed, true);
  b.onFailure({});
  assert.strictEqual(b.state, STATE.OPEN);
});

test('open breaker fast-fails and reports retryAfter', () => {
  const now = fakeClock();
  const b = new CircuitBreaker({ failureThreshold: 1, cooldownMs: 1000 }, now);
  b.tryAcquire();
  b.onFailure({});
  const gate = b.tryAcquire();
  assert.strictEqual(gate.allowed, false);
  assert.strictEqual(gate.reason, 'circuit_open');
  assert.ok(gate.retryAfterMs > 0);
});

test('only one probe allowed in half-open (single concurrent probe)', () => {
  const now = fakeClock();
  const b = new CircuitBreaker(
    { failureThreshold: 1, cooldownMs: 1000, halfOpenMaxProbes: 1 },
    now
  );
  b.tryAcquire();
  b.onFailure({});
  now.advance(1000);
  const first = b.tryAcquire();
  assert.strictEqual(first.allowed, true);
  assert.strictEqual(first.probe, true);
  // Second concurrent request is rejected while the probe is in flight.
  const second = b.tryAcquire();
  assert.strictEqual(second.allowed, false);
  assert.strictEqual(second.reason, 'circuit_half_open_probe_limit');
});

test('successful probe closes the breaker', () => {
  const now = fakeClock();
  const b = new CircuitBreaker({ failureThreshold: 1, cooldownMs: 1000 }, now);
  b.tryAcquire();
  b.onFailure({});
  now.advance(1000);
  const gate = b.tryAcquire();
  b.onSuccess({ probe: gate.probe });
  assert.strictEqual(b.state, STATE.CLOSED);
  assert.strictEqual(b.tryAcquire().allowed, true);
});

test('failed probe re-opens breaker and restarts cooldown', () => {
  const now = fakeClock();
  const b = new CircuitBreaker({ failureThreshold: 1, cooldownMs: 1000 }, now);
  b.tryAcquire();
  b.onFailure({});
  now.advance(1000);
  const gate = b.tryAcquire();
  assert.strictEqual(gate.probe, true);
  b.onFailure({ probe: gate.probe });
  assert.strictEqual(b.state, STATE.OPEN);
  // Still open immediately after.
  assert.strictEqual(b.tryAcquire().allowed, false);
  now.advance(1000);
  assert.strictEqual(b.tryAcquire().allowed, true);
});

test('success in closed state resets failure streak', () => {
  const now = fakeClock();
  const b = new CircuitBreaker({ failureThreshold: 3 }, now);
  b.tryAcquire();
  b.onFailure({});
  b.tryAcquire();
  b.onFailure({});
  b.tryAcquire();
  b.onSuccess({});
  assert.strictEqual(b.consecutiveFailures, 0);
  // Needs full threshold again to open.
  b.tryAcquire();
  b.onFailure({});
  b.tryAcquire();
  b.onFailure({});
  assert.strictEqual(b.state, STATE.CLOSED);
});
