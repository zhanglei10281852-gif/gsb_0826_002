'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const { createHttpUpstream } = require('./helpers/upstreams');
const { startProxy, staticRoute, dynamicRoute } = require('./helpers/proxy');
const { request, json, getStatus } = require('./helpers/http');

test('静态路由按路径前缀转发，动态路由运行时解析目标，管理接口可观测', async () => {
  const upA = await createHttpUpstream();
  const upB = await createHttpUpstream();
  const proxy = await startProxy([
    staticRoute(upA.port, { pathPrefix: '/a' }),
    staticRoute(upB.port, { pathPrefix: '/b' }),
    dynamicRoute(),
  ]);

  try {
    const port = proxy.address().port;

    const r1 = await request(port, { path: '/a/users?x=1' });
    assert.equal(r1.status, 200);
    assert.equal(json(r1).host, `127.0.0.1:${upA.port}`);
    assert.equal(json(r1).url, '/a/users?x=1');
    assert.ok(json(r1).xff, '应追加 X-Forwarded-For');

    const r2 = await request(port, { path: '/b' });
    assert.equal(r2.status, 200);
    assert.equal(json(r2).host, `127.0.0.1:${upB.port}`);

    // 动态路由：目标在运行时从路径段解析，前缀被剥离
    const r3 = await request(port, { path: `/__up/127.0.0.1:${upA.port}/hello?q=2` });
    assert.equal(r3.status, 200);
    const body3 = json(r3);
    assert.equal(body3.url, '/hello?q=2');
    assert.equal(body3.host, `127.0.0.1:${upA.port}`);

    // 未匹配路由
    const r4 = await request(port, { path: '/nope' });
    assert.equal(r4.status, 404);

    // 动态目标非法 / 非回环
    const r5 = await request(port, { path: '/__up/evil.example.com:1234/x' });
    assert.equal(r5.status, 400);

    // 管理接口
    const health = await request(port, { path: '/_proxy/health' });
    assert.equal(health.status, 200);
    const status = await getStatus(port);
    assert.equal(status.state, 'ready');
    assert.ok(status.targets[`http://127.0.0.1:${upA.port}`], '状态接口应列出已使用目标');
    assert.ok(status.targets[`http://127.0.0.1:${upB.port}`]);
  } finally {
    await proxy.shutdown();
    await upA.close();
    await upB.close();
  }
});

test('静态路由按 Host 头选择上游，互不干扰', async () => {
  const upA = await createHttpUpstream();
  const upB = await createHttpUpstream();
  const proxy = await startProxy([
    staticRoute(upA.port, { host: 'a.local' }),
    staticRoute(upB.port, { host: 'b.local' }),
  ]);

  try {
    const port = proxy.address().port;
    const r1 = await request(port, { path: '/x', headers: { host: 'a.local' } });
    const r2 = await request(port, { path: '/x', headers: { host: 'b.local:8080' } });
    assert.equal(r1.status, 200);
    assert.equal(r2.status, 200);
    assert.equal(json(r1).host, `127.0.0.1:${upA.port}`);
    assert.equal(json(r2).host, `127.0.0.1:${upB.port}`);
  } finally {
    await proxy.shutdown();
    await upA.close();
    await upB.close();
  }
});
