'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawn } = require('child_process');

const { createHttpUpstream, createWsUpstream } = require('./helpers/upstreams');
const { wsConnect } = require('./helpers/ws-client');
const { startProxy, staticRoute } = require('./helpers/proxy');
const { request, expectStatus } = require('./helpers/http');

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function waitFor(assertFn, timeout = 3000, interval = 25) {
  return new Promise((resolve, reject) => {
    const start = Date.now();
    const tick = () => {
      try {
        if (assertFn()) return resolve(true);
      } catch {
        // retry
      }
      if (Date.now() - start > timeout) return reject(new Error('waitFor 超时'));
      setTimeout(tick, interval);
    };
    tick();
  });
}

test('优雅停机：停止接收新连接，在途流式请求排空后退出', async () => {
  const up = await createHttpUpstream();
  up.setMode('slow-ticks'); // 约 600ms 的流式响应
  const proxy = await startProxy([staticRoute(up.port)], {
    shutdown: { drainMs: 5000 },
  });

  try {
    const port = proxy.address().port;
    const inflight = request(port, { path: '/slow' });
    await sleep(250); // 确认请求已在流式传输中

    const shutdownPromise = proxy.shutdown();

    // 停机后不再接受新 TCP 连接
    const err = await expectStatus(request(port, { path: '/new' }));
    assert.equal(err.code, 'ECONNREFUSED');

    // 在途请求被完整排空
    const res = await inflight;
    assert.equal(res.status, 200);
    assert.match(res.body.toString('utf8'), /tick 10/);
    assert.match(res.body.toString('utf8'), /end/);

    await shutdownPromise;
    assert.equal(proxy.state, 'closed');
  } finally {
    await up.close();
  }
});

test('排空超时后强制关闭：长连接（WebSocket/长请求）被释放', async () => {
  const wsUp = await createWsUpstream();
  const httpUp = await createHttpUpstream();
  httpUp.setMode('slow-ticks');
  const proxy = await startProxy(
    [
      staticRoute(wsUp.port, { pathPrefix: '/ws' }),
      staticRoute(httpUp.port, { pathPrefix: '/' }),
    ],
    { shutdown: { drainMs: 300 } }
  );

  try {
    const port = proxy.address().port;

    const ws = await wsConnect({ port, path: '/ws/tunnel' });
    let wsClosed = false;
    ws.on('closed', () => {
      wsClosed = true;
    });
    ws.send('before-shutdown');
    await new Promise((r) => ws.once('message', r));

    let httpFailed = false;
    const slow = request(port, { path: '/slow' }).catch((err) => {
      httpFailed = err;
    });

    await sleep(200);

    const t0 = Date.now();
    await proxy.shutdown();
    const elapsed = Date.now() - t0;
    assert.ok(elapsed >= 250, `应等待 drain 窗口，实际 ${elapsed}ms`);
    assert.ok(elapsed < 4000, `不应无限等待，实际 ${elapsed}ms`);

    await waitFor(() => wsClosed);
    await slow;
    assert.ok(httpFailed, '排空超时后长 HTTP 流应被中断');
    assert.equal(proxy.state, 'closed');
  } finally {
    await wsUp.close();
    await httpUp.close();
  }
});

test('CLI：同一份配置文件重启后继续可用；SIGTERM 优雅退出', async () => {
  const up = await createHttpUpstream();
  const binPath = path.join(__dirname, '..', 'bin', 'proxy.js');
  const configPath = path.join(
    os.tmpdir(),
    `odysseus-cli-${process.pid}-${Date.now()}.json`
  );
  fs.writeFileSync(
    configPath,
    JSON.stringify({
      listen: { host: '127.0.0.1', port: 0 },
      adminPath: '/_proxy',
      logLevel: 'info',
      routes: [
        { type: 'static', pathPrefix: '/', target: `http://127.0.0.1:${up.port}` },
      ],
    })
  );

  const children = [];
  const spawnCli = () => {
    const child = spawn(process.execPath, [binPath, '--config', configPath], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    children.push(child);
    let port = null;
    let timer = null;
    const ready = new Promise((resolve, reject) => {
      const onData = (chunk) => {
        const s = chunk.toString();
        const m = /listening on http:\/\/[^:]+:(\d+)/.exec(s);
        if (m && port === null) {
          port = Number(m[1]);
          clearTimeout(timer);
          resolve(port);
        }
      };
      child.stdout.on('data', onData);
      child.stderr.on('data', onData);
      child.once('error', reject);
      timer = setTimeout(() => reject(new Error('CLI 启动超时')), 8000);
    });
    const exit = new Promise((resolve) =>
      child.once('exit', (code, signal) => resolve({ code, signal }))
    );
    return { child, ready, exit };
  };

  try {
    // 第一次启动
    const first = spawnCli();
    const port1 = await first.ready;
    const r1 = await request(port1, { path: '/cli-check' });
    assert.equal(r1.status, 200);

    if (process.platform === 'win32') {
      first.child.kill();
    } else {
      first.child.kill('SIGTERM');
    }
    const exit1 = await first.exit;
    if (process.platform !== 'win32') {
      assert.equal(exit1.code, 0, 'SIGTERM 应触发优雅停机并以 0 退出');
    }

    // 使用同一份配置文件重启：配置持续可用
    const second = spawnCli();
    const port2 = await second.ready;
    const r2 = await request(port2, { path: '/cli-check-2' });
    assert.equal(r2.status, 200);
    const health = await request(port2, { path: '/_proxy/health' });
    assert.equal(health.status, 200);

    if (process.platform === 'win32') {
      second.child.kill();
    } else {
      second.child.kill('SIGTERM');
    }
    const exit2 = await second.exit;
    if (process.platform !== 'win32') {
      assert.equal(exit2.code, 0);
    }
  } finally {
    for (const c of children) {
      try {
        c.kill();
      } catch {
        /* noop */
      }
    }
    fs.rmSync(configPath, { force: true });
    await up.close();
  }
});
