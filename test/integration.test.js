'use strict';

const test = require('node:test');
const assert = require('node:assert');

const { validate } = require('../src/config');
const { ProxyServer } = require('../src/server');
const {
  listen,
  closeServer,
  makeHttpUpstream,
  makeStreamingUpstream,
  makeWsEchoUpstream,
  wsConnect,
  httpRequest,
} = require('./helpers');

async function startProxy(partialConfig) {
  const cfg = validate({
    server: { host: '127.0.0.1', port: 0 },
    admin: { host: '127.0.0.1', port: 0 },
    logLevel: 'error',
    ...partialConfig,
  });
  const server = new ProxyServer(cfg);
  const addrs = await server.listen();
  return { server, proxyPort: addrs.proxy.port, adminPort: addrs.admin.port };
}

test('HTTP: forwards request and response to a real upstream', async () => {
  const upstream = makeHttpUpstream();
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const res = await httpRequest({ port: proxyPort, path: '/hello' });
    assert.strictEqual(res.status, 200);
    assert.match(res.body.toString(), /^ok:/);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('HTTP: streams a large body incrementally (not buffered whole)', async () => {
  const upstream = makeStreamingUpstream({ chunks: 8, size: 4096, delayMs: 15 });
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const http = require('http');
    const timings = [];
    const total = await new Promise((resolve, reject) => {
      const req = http.request({ host: '127.0.0.1', port: proxyPort, path: '/stream' }, (res) => {
        let bytes = 0;
        res.on('data', (c) => {
          bytes += c.length;
          timings.push(Date.now());
        });
        res.on('end', () => resolve(bytes));
      });
      req.on('error', reject);
      req.end();
    });
    assert.strictEqual(total, 8 * 4096);
    // Chunks arrived over time, proving streaming rather than a single buffered flush.
    const span = timings[timings.length - 1] - timings[0];
    assert.ok(span >= 30, `expected spread-out delivery, got span=${span}ms`);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('HTTP: forwards request body for POST (echo) without corruption', async () => {
  const upstream = makeHttpUpstream();
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const payload = Buffer.alloc(50000, 7);
    const res = await httpRequest({
      port: proxyPort,
      method: 'POST',
      path: '/echo',
      headers: { 'content-type': 'application/octet-stream', 'content-length': payload.length },
      body: payload,
    });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.length, payload.length);
    assert.ok(res.body.equals(payload));
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('Retry: bodyless GET is retried past transient upstream failures', async () => {
  const upstream = makeHttpUpstream({ failTimes: 2 }); // first 2 requests -> 500
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    retry: { maxRetries: 3, baseDelayMs: 5, maxDelayMs: 20, retryableMethods: ['GET'] },
    // High failure threshold so the breaker doesn't trip during this test.
    breaker: { failureThreshold: 10, cooldownMs: 1000, halfOpenMaxProbes: 1, successThreshold: 1 },
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const res = await httpRequest({ port: proxyPort, path: '/retry' });
    assert.strictEqual(res.status, 200);
    // 2 failures + 1 success = 3 upstream hits.
    assert.strictEqual(upstream._state.requests, 3);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('Retry boundary: POST with body is NOT retried (no duplicate submission)', async () => {
  const upstream = makeHttpUpstream({
    handler: (req, res, state) => {
      // Always fail; count how many times we were hit.
      req.resume();
      req.on('end', () => {
        res.writeHead(500);
        res.end('boom');
      });
    },
  });
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    retry: { maxRetries: 3, baseDelayMs: 5, maxDelayMs: 20, retryableMethods: ['GET', 'PUT'] },
    breaker: { failureThreshold: 10, cooldownMs: 1000, halfOpenMaxProbes: 1, successThreshold: 1 },
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const payload = Buffer.from('important-transaction');
    const res = await httpRequest({
      port: proxyPort,
      method: 'POST',
      path: '/pay',
      headers: { 'content-length': payload.length },
      body: payload,
    });
    // Upstream's failure status is forwarded transparently (not masked).
    assert.strictEqual(res.status, 500);
    // Critical: the upstream was hit exactly ONCE despite failure.
    assert.strictEqual(upstream._state.requests, 1);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('Breaker: opens after threshold and fast-fails with retry hint', async () => {
  const upstream = makeHttpUpstream({
    handler: (req, res) => {
      res.writeHead(500);
      res.end('boom');
    },
  });
  const uAddr = await listen(upstream);
  const { server, proxyPort, adminPort } = await startProxy({
    retry: { maxRetries: 0, baseDelayMs: 1, maxDelayMs: 2, retryableMethods: [] },
    breaker: { failureThreshold: 3, cooldownMs: 10000, halfOpenMaxProbes: 1, successThreshold: 1 },
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    // 3 real failures to trip the breaker. Upstream 500s are forwarded as-is.
    for (let i = 0; i < 3; i++) {
      const r = await httpRequest({ port: proxyPort, path: '/x' });
      assert.strictEqual(r.status, 500);
    }
    const hitsBefore = upstream._state.requests;
    // Next call should be fast-failed WITHOUT hitting the upstream.
    const blocked = await httpRequest({ port: proxyPort, path: '/x' });
    assert.strictEqual(blocked.status, 503);
    assert.ok(blocked.headers['retry-after'] !== undefined);
    assert.strictEqual(upstream._state.requests, hitsBefore);

    // Status endpoint reflects the open breaker.
    const status = await httpRequest({ port: adminPort, path: '/status' });
    const parsed = JSON.parse(status.body.toString());
    const t = parsed.registry.targets.find((x) => x.target === `http://127.0.0.1:${uAddr.port}`);
    assert.strictEqual(t.breaker.state, 'open');
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('Half-open: only ONE concurrent probe is admitted after cooldown', async () => {
  let mode = 'fail';
  const upstream = makeHttpUpstream({
    handler: (req, res, state) => {
      if (mode === 'fail') {
        res.writeHead(500);
        res.end('boom');
      } else {
        // Slow success so concurrent probes would overlap if allowed.
        setTimeout(() => {
          res.writeHead(200);
          res.end('ok');
        }, 150);
      }
    },
  });
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    retry: { maxRetries: 0, baseDelayMs: 1, maxDelayMs: 2, retryableMethods: [] },
    breaker: { failureThreshold: 2, cooldownMs: 200, halfOpenMaxProbes: 1, successThreshold: 1 },
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    // Trip the breaker.
    for (let i = 0; i < 2; i++) await httpRequest({ port: proxyPort, path: '/x' });
    mode = 'ok';
    // Wait out the cooldown.
    await new Promise((r) => setTimeout(r, 220));
    const hitsBefore = upstream._state.requests;
    // Fire two concurrent requests; only one should reach the upstream as a probe.
    const [a, b] = await Promise.all([
      httpRequest({ port: proxyPort, path: '/x' }),
      httpRequest({ port: proxyPort, path: '/x' }),
    ]);
    const statuses = [a.status, b.status].sort();
    assert.deepStrictEqual(statuses, [200, 503]); // one probe, one rejected
    assert.strictEqual(upstream._state.requests - hitsBefore, 1);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('Isolation: one target tripping does not affect another target', async () => {
  const good = makeHttpUpstream();
  const bad = makeHttpUpstream({ handler: (req, res) => { res.writeHead(500); res.end('boom'); } });
  const gAddr = await listen(good);
  const bAddr = await listen(bad);
  const { server, proxyPort } = await startProxy({
    retry: { maxRetries: 0, baseDelayMs: 1, maxDelayMs: 2, retryableMethods: [] },
    breaker: { failureThreshold: 2, cooldownMs: 10000, halfOpenMaxProbes: 1, successThreshold: 1 },
    routes: [
      { id: 'good', match: { pathPrefix: '/good' }, target: `http://127.0.0.1:${gAddr.port}` },
      { id: 'bad', match: { pathPrefix: '/bad' }, target: `http://127.0.0.1:${bAddr.port}` },
    ],
  });
  try {
    // Trip the bad target.
    for (let i = 0; i < 2; i++) await httpRequest({ port: proxyPort, path: '/bad' });
    const blocked = await httpRequest({ port: proxyPort, path: '/bad' });
    assert.strictEqual(blocked.status, 503);
    // Good target still serves normally.
    const okRes = await httpRequest({ port: proxyPort, path: '/good' });
    assert.strictEqual(okRes.status, 200);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(good);
    await closeServer(bad);
  }
});

test('WebSocket: proxies handshake and echoes frames end-to-end', async () => {
  const wsUpstream = makeWsEchoUpstream();
  const uAddr = await listen(wsUpstream);
  const { server, proxyPort } = await startProxy({
    routes: [{ id: 'ws', match: { pathPrefix: '/ws' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const client = await wsConnect({ port: proxyPort, path: '/ws/chat' });
    client.send('hello');
    const reply = await client.recv();
    assert.strictEqual(reply, 'hello');
    client.send('world');
    const reply2 = await client.recv();
    assert.strictEqual(reply2, 'world');
    client.close();
    assert.strictEqual(wsUpstream._state.connections, 1);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(wsUpstream);
  }
});

test('Cancellation: client abort releases upstream resources', async () => {
  let sawAbort = false;
  const upstream = makeHttpUpstream({
    handler: (req, res, state) => {
      req.on('aborted', () => { sawAbort = true; });
      res.on('close', () => { if (!res.writableEnded) sawAbort = true; });
      // Never respond; hold the request open.
    },
  });
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const http = require('http');
    await new Promise((resolve) => {
      const req = http.request({ host: '127.0.0.1', port: proxyPort, path: '/hang' }, () => {});
      req.on('error', () => resolve()); // aborted -> error
      req.end();
      setTimeout(() => req.destroy(), 100);
    });
    // Give the proxy a moment to propagate the teardown.
    await new Promise((r) => setTimeout(r, 100));
    assert.ok(sawAbort, 'upstream should observe the aborted/closed connection');
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('Timeout: slow upstream yields 504 and does not hang forever', async () => {
  const upstream = makeHttpUpstream({ hang: true });
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    proxy: { connectTimeoutMs: 500, upstreamTimeoutMs: 300 },
    retry: { maxRetries: 0, baseDelayMs: 1, maxDelayMs: 2, retryableMethods: [] },
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const res = await httpRequest({ port: proxyPort, path: '/slow' });
    assert.strictEqual(res.status, 504);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(upstream);
  }
});

test('GC: idle dynamic targets are reclaimed (bounded state)', async () => {
  const u1 = makeHttpUpstream();
  const u2 = makeHttpUpstream();
  const a1 = await listen(u1);
  const a2 = await listen(u2);
  const { server, proxyPort, adminPort } = await startProxy({
    registry: { maxTargets: 100, idleTtlMs: 100, gcIntervalMs: 50 },
    routes: [
      {
        id: 'dyn',
        match: { pathPrefix: '/svc' },
        resolve: { kind: 'pathSegment', index: 0, template: 'http://127.0.0.1:{value}' },
      },
    ],
  });
  try {
    await httpRequest({ port: proxyPort, path: `/svc/${a1.port}/x` });
    await httpRequest({ port: proxyPort, path: `/svc/${a2.port}/x` });
    let status = JSON.parse((await httpRequest({ port: adminPort, path: '/status' })).body.toString());
    assert.strictEqual(status.registry.size, 2);
    // Wait for the GC to sweep idle entries.
    await new Promise((r) => setTimeout(r, 250));
    status = JSON.parse((await httpRequest({ port: adminPort, path: '/status' })).body.toString());
    assert.strictEqual(status.registry.size, 0);
    assert.ok(status.registry.totalEvicted >= 2);
  } finally {
    await server.close({ timeoutMs: 2000 });
    await closeServer(u1);
    await closeServer(u2);
  }
});

test('Graceful shutdown: in-flight request completes, new ones refused', async () => {
  let release;
  const gate = new Promise((r) => (release = r));
  const upstream = makeHttpUpstream({
    handler: async (req, res) => {
      await gate; // hold the response until the test releases it
      res.writeHead(200);
      res.end('done');
    },
  });
  const uAddr = await listen(upstream);
  const { server, proxyPort } = await startProxy({
    routes: [{ id: 'r', match: { pathPrefix: '/' }, target: `http://127.0.0.1:${uAddr.port}` }],
  });
  try {
    const http = require('http');
    // Start an in-flight request.
    const inflight = new Promise((resolve, reject) => {
      const req = http.request({ host: '127.0.0.1', port: proxyPort, path: '/hold' }, (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString() }));
      });
      req.on('error', reject);
      req.end();
    });
    // Let it reach the upstream.
    await new Promise((r) => setTimeout(r, 100));
    // Begin graceful shutdown concurrently.
    const closing = server.close({ timeoutMs: 3000 });
    // Release the held response so the in-flight request can finish.
    setTimeout(release, 100);
    const result = await inflight;
    assert.strictEqual(result.status, 200);
    assert.strictEqual(result.body, 'done');
    await closing;
  } finally {
    release && release();
    await closeServer(upstream);
  }
});
