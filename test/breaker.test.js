'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const { createHttpUpstream } = require('./helpers/upstreams');
const { startProxy, staticRoute, dynamicRoute, targetKey } = require('./helpers/proxy');
const { request, json, getStatus } = require('./helpers/http');

const FAST_BREAKER = {
  circuitBreaker: {
    failureThreshold: 3,
    openCooldownMs: 200,
    idleTtlMs: 60000,
    sweepIntervalMs: 30000,
  },
  retry: { maxAttempts: 1, methods: ['GET', 'HEAD', 'OPTIONS'], maxBodyBufferBytes: 65536 },
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('连续失败达到阈值后打开熔断：快速拒绝、不拨号、返回 Retry-After', async () => {
  const up = await createHttpUpstream();
  up.setMode('reset-pre-headers');
  const proxy = await startProxy([staticRoute(up.port)], FAST_BREAKER);

  try {
    const port = proxy.address().port;
    for (let i = 0; i < 3; i += 1) {
      const r = await request(port, { path: '/x' });
      assert.equal(r.status, 502, `第 ${i + 1} 次应是 502`);
    }
    assert.equal(up.count, 3);

    const opened = await request(port, { path: '/x' });
    assert.equal(opened.status, 503);
    assert.ok(opened.headers['retry-after'], '503 必须携带 Retry-After');
    const body = json(opened);
    assert.equal(body.error, 'upstream_circuit_open');
    assert.ok(body.retryAfterMs > 0);

    // 打开期间不再向上游拨号
    assert.equal(up.count, 3);

    const status = await getStatus(port);
    const breaker = status.targets[targetKey(up.port)];
    assert.equal(breaker.state, 'open');
    assert.equal(breaker.consecutiveFailures, 3);
    assert.ok(breaker.totals.rejected >= 1);
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('冷却结束后半开只放行一个探测：并发请求仅 1 个到达上游，探测成功即恢复', async () => {
  const up = await createHttpUpstream();
  up.setMode('reset-pre-headers');
  const proxy = await startProxy([staticRoute(up.port)], FAST_BREAKER);

  try {
    const port = proxy.address().port;
    for (let i = 0; i < 3; i += 1) {
      await request(port, { path: '/x' });
    }
    assert.equal((await getStatus(port)).targets[targetKey(up.port)].state, 'open');

    // 冷却期内：上游切换为“挂起不响应”，等待冷却结束
    up.setMode('hold');
    await sleep(320);

    // 并发 8 个请求：恰好 1 个成为探测（挂起在上游），其余被快速拒绝
    const promises = Array.from({ length: 8 }, (_, i) =>
      request(port, { path: `/probe-${i}` })
    );
    const outcomes = await Promise.all(
      promises.map((p) =>
        Promise.race([
          p.then((r) => ({ settled: true, status: r.status })),
          sleep(600).then(() => ({ settled: false })),
        ])
      )
    );
    const fast503 = outcomes.filter((o) => o.settled && o.status === 503);
    const pending = outcomes.filter((o) => !o.settled);
    assert.equal(fast503.length, 7, '7 个并发请求应被半开熔断快速拒绝');
    assert.equal(pending.length, 1, '应恰好有 1 个探测请求挂起');
    assert.equal(up.held.length, 1, '上游只应收到 1 个探测请求');
    assert.equal(up.count, 4, '失败 3 次 + 探测 1 次');

    // 探测成功 → 挂起的请求收到 200，熔断关闭
    up.releaseHeld(200);
    const probeResults = await Promise.all(promises);
    assert.equal(probeResults.filter((r) => r.status === 200).length, 1);

    up.setMode('echo');
    const after = await request(port, { path: '/after' });
    assert.equal(after.status, 200);
    const status = await getStatus(port);
    assert.equal(status.targets[targetKey(up.port)].state, 'closed');
    assert.equal(status.targets[targetKey(up.port)].consecutiveFailures, 0);
  } finally {
    up.releaseHeld(200);
    await proxy.shutdown();
    await up.close();
  }
});

test('半开探测失败则重新隔离；再次冷却后探测成功才恢复', async () => {
  const up = await createHttpUpstream();
  up.setMode('reset-pre-headers');
  const proxy = await startProxy([staticRoute(up.port)], FAST_BREAKER);

  try {
    const port = proxy.address().port;
    for (let i = 0; i < 3; i += 1) await request(port, { path: '/x' });

    await sleep(320);
    up.setMode('status-500');
    const probe = await request(port, { path: '/probe' });
    assert.equal(probe.status, 500, '探测响应应原样透传');

    // 探测失败 → 立即重新打开，后续请求继续被快速拒绝
    const again = await request(port, { path: '/x' });
    assert.equal(again.status, 503);
    assert.equal(
      (await getStatus(port)).targets[targetKey(up.port)].state,
      'open'
    );

    // 再次冷却，上游恢复
    await sleep(320);
    up.setMode('echo');
    const recovered = await request(port, { path: '/ok' });
    assert.equal(recovered.status, 200);
    assert.equal(
      (await getStatus(port)).targets[targetKey(up.port)].state,
      'closed'
    );
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('一个目标熔断不影响其他目标（静态路由与动态路由均独立）', async () => {
  const upA = await createHttpUpstream();
  const upB = await createHttpUpstream();
  upA.setMode('reset-pre-headers');
  const proxy = await startProxy(
    [
      staticRoute(upA.port, { pathPrefix: '/a' }),
      staticRoute(upB.port, { pathPrefix: '/b' }),
      dynamicRoute(),
    ],
    FAST_BREAKER
  );

  try {
    const port = proxy.address().port;
    // 打挂 A
    for (let i = 0; i < 4; i += 1) {
      await request(port, { path: '/a/x' });
    }
    const statusA = await getStatus(port);
    assert.equal(statusA.targets[targetKey(upA.port)].state, 'open');

    // B 全程可用
    for (let i = 0; i < 5; i += 1) {
      const r = await request(port, { path: `/b/${i}` });
      assert.equal(r.status, 200, `健康目标 B 第 ${i} 次请求应成功`);
    }

    // 动态解析出的目标同样独立：另一个回环端口可用
    const dyn = await request(port, { path: `/__up/127.0.0.1:${upB.port}/ping` });
    assert.equal(dyn.status, 200);

    // A 仍然拒绝
    const rA = await request(port, { path: '/a/y' });
    assert.equal(rA.status, 503);

    const finalStatus = await getStatus(port);
    assert.equal(finalStatus.targets[targetKey(upA.port)].state, 'open');
    assert.equal(finalStatus.targets[targetKey(upB.port)].state, 'closed');
  } finally {
    await proxy.shutdown();
    await upA.close();
    await upB.close();
  }
});
