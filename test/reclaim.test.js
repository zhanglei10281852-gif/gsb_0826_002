'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const { createHttpUpstream } = require('./helpers/upstreams');
const { startProxy, staticRoute, dynamicRoute, targetKey } = require('./helpers/proxy');
const { request, getStatus } = require('./helpers/http');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('长期空闲的目标熔断状态被有界回收，回收后再次访问可重建', async () => {
  const upDyn = await createHttpUpstream();
  const upStatic = await createHttpUpstream();
  const proxy = await startProxy([staticRoute(upStatic.port, { pathPrefix: '/s' }), dynamicRoute()], {
    circuitBreaker: {
      failureThreshold: 5,
      openCooldownMs: 200,
      idleTtlMs: 300,
      sweepIntervalMs: 80,
    },
  });

  try {
    const port = proxy.address().port;
    const dynKey = targetKey(upDyn.port);
    const staticKey = targetKey(upStatic.port);

    const r1 = await request(port, { path: `/__up/127.0.0.1:${upDyn.port}/hello` });
    assert.equal(r1.status, 200);
    const r2 = await request(port, { path: '/s/hello' });
    assert.equal(r2.status, 200);

    let st = await getStatus(port);
    assert.ok(st.targets[dynKey], '动态目标使用后应出现在状态接口');
    assert.ok(st.targets[staticKey], '静态目标使用后应出现在状态接口');

    // 等待超过 idleTtl，定期清扫应回收两个空闲目标
    await sleep(700);
    st = await getStatus(port);
    assert.equal(st.targets[dynKey], undefined, '空闲动态目标应被回收');
    assert.equal(st.targets[staticKey], undefined, '空闲静态目标也应被回收');
    assert.equal(Object.keys(st.targets).length, 0);

    // 回收后再次访问：状态即时重建，功能正常
    const r3 = await request(port, { path: `/__up/127.0.0.1:${upDyn.port}/again` });
    assert.equal(r3.status, 200);
    st = await getStatus(port);
    assert.ok(st.targets[dynKey], '目标状态应被重新创建');
  } finally {
    await proxy.shutdown();
    await upDyn.close();
    await upStatic.close();
  }
});
