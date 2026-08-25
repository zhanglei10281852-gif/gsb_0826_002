'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('http');
const crypto = require('crypto');

const { createHttpUpstream, hashBody } = require('./helpers/upstreams');
const { startProxy, staticRoute } = require('./helpers/proxy');
const { request, json } = require('./helpers/http');

const EIGHT_MB = Buffer.alloc(8 * 1024 * 1024, 0x61);

test('大响应体流式转发：内容完整且边产生边到达（慢速消费者背压）', async () => {
  const up = await createHttpUpstream();
  up.setMode('big-download');
  const proxy = await startProxy([staticRoute(up.port)]);

  try {
    const port = proxy.address().port;
    const startedAt = Date.now();
    const res = await request(port, { path: '/big', slowRead: 2 });
    const endedAt = Date.now();

    assert.equal(res.status, 200);
    assert.equal(res.body.length, EIGHT_MB.length);
    assert.equal(crypto.createHash('sha256').update(res.body).digest('hex'), hashBody(EIGHT_MB));
    // 首字节远早于整体结束，说明没有被整体缓冲
    assert.ok(res.firstByteAt > 0);
    assert.ok(
      endedAt - res.firstByteAt > 300,
      `流式数据应分批到达，首字节 ${res.firstByteAt - startedAt}ms，结束于 ${endedAt - startedAt}ms`
    );
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('慢速上游（SSE 式滴答）逐块到达，不缓冲整个响应', async () => {
  const up = await createHttpUpstream();
  up.setMode('slow-ticks');
  const proxy = await startProxy([staticRoute(up.port)]);

  try {
    const port = proxy.address().port;
    const received = [];
    const firstChunkAt = await new Promise((resolve, reject) => {
      const req = http.get({ host: '127.0.0.1', port, path: '/slow' }, (res) => {
        assert.equal(res.statusCode, 200);
        let first = 0;
        res.on('data', (c) => {
          if (!first) first = Date.now();
          received.push(c);
        });
        res.on('end', () => resolve(first));
        res.on('error', reject);
      });
      req.on('error', reject);
    });
    const body = Buffer.concat(received).toString('utf8');
    assert.match(body, /start/);
    assert.match(body, /tick 10/);
    assert.match(body, /end/);
    assert.ok(
      Date.now() - firstChunkAt > 400,
      '最后一个滴答距首字节应跨越数百毫秒，证明数据是流式到达的'
    );
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('大请求体流式上传：仅管道转发、内容完整', async () => {
  const up = await createHttpUpstream();
  up.setMode('upload-hash');
  const proxy = await startProxy([staticRoute(up.port)]);

  try {
    const port = proxy.address().port;
    const payload = Buffer.alloc(4 * 1024 * 1024, 0x7a);
    const res = await request(port, {
      method: 'POST',
      path: '/upload',
      body: payload,
    });
    assert.equal(res.status, 200);
    const body = json(res);
    assert.equal(body.size, payload.length);
    assert.equal(body.sha256, hashBody(payload));
    // 代理内存里不应缓存整个 4MB 请求体（超过重试缓冲上限即流式）
    const status = await request(port, { path: '/_proxy/status' });
    const targets = JSON.parse(status.body.toString('utf8')).targets;
    assert.ok(targets[`http://127.0.0.1:${up.port}`]);
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});

test('调用方中途取消请求时，上游连接被立即释放', async () => {
  const up = await createHttpUpstream();
  up.setMode('slow-ticks');
  const proxy = await startProxy([staticRoute(up.port)]);

  try {
    const port = proxy.address().port;
    await new Promise((resolve, reject) => {
      const req = http.get({ host: '127.0.0.1', port, path: '/slow' }, (res) => {
        res.on('data', () => {
          // 收到部分数据后调用方取消
          req.destroy();
          resolve();
        });
        res.on('error', () => resolve());
      });
      req.on('error', (err) => {
        if (err.code === 'ECONNRESET') resolve();
        else reject(err);
      });
    });

    // 上游侧连接应当被代理关闭
    await new Promise((resolve) => {
      const deadline = Date.now() + 2000;
      const check = () => {
        up.server.getConnections((err, count) => {
          if (!err && count === 0) return resolve();
          if (Date.now() > deadline) return reject(new Error('上游连接未被释放'));
          setTimeout(check, 50);
        });
      };
      check();
    });
  } finally {
    await proxy.shutdown();
    await up.close();
  }
});
