'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const net = require('net');

const { createWsUpstream } = require('./helpers/upstreams');
const { wsConnect } = require('./helpers/ws-client');
const { startProxy, staticRoute, dynamicRoute } = require('./helpers/proxy');
const { getStatus } = require('./helpers/http');

function getDeadPort() {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once('error', reject);
    s.listen(0, '127.0.0.1', () => {
      const port = s.address().port;
      s.close(() => resolve(port));
    });
  });
}

function waitFor(assertFn, timeout = 2000, interval = 25) {
  return new Promise((resolve, reject) => {
    const start = Date.now();
    const tick = () => {
      try {
        const v = assertFn();
        if (v) return resolve(v);
      } catch (e) {
        // retry
      }
      if (Date.now() - start > timeout) return reject(new Error('waitFor 超时'));
      setTimeout(tick, interval);
    };
    tick();
  });
}

function once(emitter, event) {
  return new Promise((resolve) => emitter.once(event, (...args) => resolve(args)));
}

test('WebSocket 经静态路由建链并双向回声（含大消息）', async () => {
  const wsUp = await createWsUpstream();
  const proxy = await startProxy([staticRoute(wsUp.port)]);

  try {
    const port = proxy.address().port;
    const client = await wsConnect({ port, path: '/ws', headersHost: 'ws.local' });

    await waitFor(() => wsUp.openCount === 1);

    client.send('hello');
    const [msg1] = await once(client, 'message');
    assert.equal(msg1, 'hello');

    // 大消息（跨多个 TCP 段到达上游，验证帧流式重组）
    const big = 'x'.repeat(1024 * 1024);
    client.send(big);
    const [msg2] = await once(client, 'message');
    assert.equal(msg2.length, big.length);
    assert.equal(msg2, big);

    client.close();
    await waitFor(() => wsUp.openCount === 0);
  } finally {
    await proxy.shutdown();
    await wsUp.close();
  }
});

test('WebSocket 经动态路由建链；客户端断开后上游同步释放', async () => {
  const wsUp = await createWsUpstream();
  const proxy = await startProxy([dynamicRoute()]);

  try {
    const port = proxy.address().port;
    const client = await wsConnect({
      port,
      path: `/__up/127.0.0.1:${wsUp.port}/socket`,
    });
    await waitFor(() => wsUp.openCount === 1);

    client.send('via-dynamic');
    const [msg] = await once(client, 'message');
    assert.equal(msg, 'via-dynamic');

    client.close();
    await waitFor(() => wsUp.openCount === 0);
  } finally {
    await proxy.shutdown();
    await wsUp.close();
  }
});

test('上游拒绝升级时原样转发其 HTTP 状态码并计入熔断失败', async () => {
  const wsUp = await createWsUpstream({ rejectStatus: 403 });
  const proxy = await startProxy([staticRoute(wsUp.port)]);

  try {
    const port = proxy.address().port;
    await assert.rejects(
      () => wsConnect({ port, path: '/ws' }),
      (err) => err.status === 403
    );

    const status = await getStatus(port);
    const breaker = status.targets[`http://127.0.0.1:${wsUp.port}`];
    assert.ok(breaker);
    assert.equal(breaker.consecutiveFailures, 1);
  } finally {
    await proxy.shutdown();
    await wsUp.close();
  }
});

test('WebSocket 目标熔断打开后升级请求被 503 快速拒绝', async () => {
  const dead = await getDeadPort();
  const proxy = await startProxy([dynamicRoute()]);

  try {
    const port = proxy.address().port;
    // 连续 5 次建链失败（连接被拒）达到阈值
    for (let i = 0; i < 5; i += 1) {
      await assert.rejects(() =>
        wsConnect({ port, path: `/__up/127.0.0.1:${dead}/ws` })
      );
    }
    // 第 6 次：熔断器打开，不拨号直接 503 + Retry-After
    const err = await wsConnect({ port, path: `/__up/127.0.0.1:${dead}/ws` }).then(
      () => null,
      (e) => e
    );
    assert.ok(err, '应被拒绝');
    assert.equal(err.status, 503);

    const status = await getStatus(port);
    const breaker = status.targets[`http://127.0.0.1:${dead}`];
    assert.equal(breaker.state, 'open');
    assert.ok(breaker.retryAfterMs > 0);
  } finally {
    await proxy.shutdown();
  }
});
