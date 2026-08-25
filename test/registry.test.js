'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { TargetRegistry } = require('../src/registry');

function fakeClock(start = 0) {
  let t = start;
  const now = () => t;
  now.advance = (ms) => (t += ms);
  return now;
}

test('registry creates and reuses per-target entries', () => {
  const reg = new TargetRegistry({ maxTargets: 10 }, {});
  const a = reg.get('http://a');
  const b = reg.get('http://a');
  assert.strictEqual(a, b);
  assert.strictEqual(reg.size(), 1);
  reg.get('http://b');
  assert.strictEqual(reg.size(), 2);
});

test('registry enforces LRU capacity bound', () => {
  const reg = new TargetRegistry({ maxTargets: 2 }, {});
  reg.get('http://a');
  reg.get('http://b');
  // Touch a so b becomes least-recently-used.
  reg.get('http://a');
  reg.get('http://c'); // evicts b
  assert.strictEqual(reg.size(), 2);
  assert.strictEqual(reg.has('http://a'), true);
  assert.strictEqual(reg.has('http://c'), true);
  assert.strictEqual(reg.has('http://b'), false);
  assert.strictEqual(reg.totalEvicted, 1);
});

test('registry sweeps idle entries beyond TTL', () => {
  const now = fakeClock();
  const reg = new TargetRegistry({ maxTargets: 100, idleTtlMs: 1000 }, {}, now);
  reg.get('http://a');
  now.advance(500);
  reg.get('http://b');
  now.advance(600); // a is now 1100ms idle, b is 600ms idle
  const removed = reg.sweep();
  assert.strictEqual(removed, 1);
  assert.strictEqual(reg.has('http://a'), false);
  assert.strictEqual(reg.has('http://b'), true);
});

test('re-seen target after eviction starts fresh (closed)', () => {
  const reg = new TargetRegistry({ maxTargets: 1 }, { failureThreshold: 1 });
  const a = reg.get('http://a');
  a.breaker.tryAcquire();
  a.breaker.onFailure({});
  assert.strictEqual(a.breaker.state, 'open');
  reg.get('http://b'); // evicts a
  const a2 = reg.get('http://a'); // fresh entry
  assert.strictEqual(a2.breaker.state, 'closed');
});

test('isolation: one target failing does not change another target breaker', () => {
  const reg = new TargetRegistry({ maxTargets: 10 }, { failureThreshold: 1 });
  const a = reg.get('http://a');
  const b = reg.get('http://b');
  a.breaker.tryAcquire();
  a.breaker.onFailure({});
  assert.strictEqual(a.breaker.state, 'open');
  assert.strictEqual(b.breaker.state, 'closed');
});
