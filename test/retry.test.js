'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const { createHttpUpstream, hashBody } = require('./helpers/upstreams');
const { startProxy, staticRoute, targetKey } = require('./helpers/proxy');
const { request, json, getStatus, expectStatus } = require('./helpers/http');

test('GET 在返回响应头之前连接失败：自动重试且第二次成功', async () => {
  const up = await createHttpUpstream();
  up.setMode('flaky-reset-once');
  const proxy = await startProxy([staticRoute(up.port)]);

  try {
    const port = proxy.address().port;
    const res = await request(port, { path: '/retry-me' });
    assert.equal(res.status, 200);
    assert.equal(json(res).n, 2, '第二次尝试应成功');
    assert.equal(up.count, 2, '上游应恰好收到 2 次请求（1 次失败 + 1 次重试）');

    const status = await getStatus(port);
    const breaker = status.targets[targetKey(up.port)];
    assert.equal(breaker.state, 'closed');
    assert.equal(breaker.totals.failures, 1, '失败应计入累计统计');
    assert.equal(breaker.consecutiveFailures, 0, '成功后连续失败计数应清零');
    assert.equal(breaker.totals.successes, 1);
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('上游响应头超时：按最大次数重试后返回 504', async () => {
  const up = await createHttpUpstream();
  up.setMode('hold');
  const proxy = await startProxy([staticRoute(up.port)], {
    retry: { maxAttempts: 2, methods: ['GET', 'HEAD', 'OPTIONS'], maxBodyBufferBytes: 65536 },
    timeouts: { connectMs: 1000, headersMs: 300, idleMs: 5000 },
  });

  try {
    const port = proxy.address().port;
    const res = await request(port, { path: '/never' });
    assert.equal(res.status, 504);
    assert.equal(up.count, 2, '应重试 1 次（共 2 次拨号）');
  } finally {
    up.releaseHeld(200);
    await proxy.shutdown();
    await up.close();
  }
});

test('响应已经开始返回后中断：绝不重试（防止重复/半响应）', async () => {
  const up = await createHttpUpstream();
  up.setMode('reset-mid-body');
  const proxy = await startProxy([staticRoute(up.port)]);

  try {
    const port = proxy.address().port;
    const err = await expectStatus(request(port, { path: '/partial' }));
    assert.ok(['ECONNRESET', 'EABORTED', 'EPIPE'].includes(err.code), `意外错误码: ${err.code}`);
    assert.equal(up.count, 1, '响应已开始，不得重试');
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('POST 流式请求体失败不重试：上游只收到 1 次提交', async () => {
  const up = await createHttpUpstream();
  up.setMode('flaky-reset-once');
  const proxy = await startProxy([staticRoute(up.port)]);

  try {
    const port = proxy.address().port;
    const payload = Buffer.alloc(1024 * 1024, 0x5a); // 远超 64KB 缓冲上限 → 流式
    const res = await request(port, { method: 'POST', path: '/submit', body: payload });
    assert.equal(res.status, 502);
    assert.equal(up.count, 1, 'POST 不得自动重试，请求体不得重复发送');
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('幂等方法 + 小请求体：缓冲后可安全重放，第二次成功', async () => {
  const up = await createHttpUpstream();
  up.setMode('flaky-upload');
  const proxy = await startProxy([staticRoute(up.port)], {
    retry: { maxAttempts: 2, methods: ['GET', 'HEAD', 'PUT'], maxBodyBufferBytes: 65536 },
  });

  try {
    const port = proxy.address().port;
    const payload = Buffer.from(JSON.stringify({ name: 'demo', size: 7 }), 'utf8');
    const res = await request(port, { method: 'PUT', path: '/resource/1', body: payload });
    assert.equal(res.status, 200);
    const body = json(res);
    assert.equal(body.size, payload.length);
    assert.equal(body.sha256, hashBody(payload));
    assert.equal(up.count, 2, '首次失败、重放第二次成功');
    assert.equal(up.uploads.length, 1, '只有第二次尝试完整接收并处理了请求体');
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('幂等方法但请求体超过缓冲上限：流式发送，失败不重试', async () => {
  const up = await createHttpUpstream();
  up.setMode('flaky-reset-once');
  const proxy = await startProxy([staticRoute(up.port)], {
    retry: { maxAttempts: 2, methods: ['GET', 'HEAD', 'PUT'], maxBodyBufferBytes: 65536 },
  });

  try {
    const port = proxy.address().port;
    const payload = Buffer.alloc(200 * 1024, 0x33);
    const res = await request(port, { method: 'PUT', path: '/big', body: payload });
    assert.equal(res.status, 502);
    assert.equal(up.count, 1, '大请求体已流式发出，不能重放');
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});
