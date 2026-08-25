'use strict';

const http = require('http');
const { once } = require('events');

const { createRouter } = require('./router');
const { BreakerRegistry } = require('./breaker');
const { forwardHttp, sendJson } = require('./proxy');
const { handleUpgrade, writeRawResponse } = require('./ws');
const { createLogger } = require('./logger');
const { validateConfig } = require('./config');

const STATE_STARTING = 'starting';
const STATE_READY = 'ready';
const STATE_SHUTTING_DOWN = 'shutting_down';
const STATE_CLOSED = 'closed';

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function createProxyServer(rawConfig) {
  const config = validateConfig(rawConfig, rawConfig.__source || '<inline>');
  const logger = createLogger(config.logLevel);
  const router = createRouter(config.routes);
  const registry = new BreakerRegistry(config.circuitBreaker, logger);

  const startedAt = Date.now();
  let state = STATE_STARTING;
  let inFlight = 0;
  let shutdownPromise = null;
  const sockets = new Set();

  const server = http.createServer();

  server.on('connection', (sock) => {
    sockets.add(sock);
    sock._odysseusActive = 0;
    sock.on('close', () => sockets.delete(sock));
  });

  function isAdminUrl(url) {
    const pathname = url.split('?')[0];
    return (
      pathname === config.adminPath ||
      pathname === config.adminPath + '/' ||
      pathname.startsWith(config.adminPath + '/')
    );
  }

  function handleAdmin(req, res) {
    const pathname = req.url.split('?')[0].replace(/\/+$/, '') || '/';
    const statusPath = (config.adminPath + '/status').replace(/\/+$/, '');
    const healthPath = (config.adminPath + '/health').replace(/\/+$/, '');

    if (req.method !== 'GET') {
      sendJson(res, 405, { error: 'method_not_allowed', message: '管理接口仅支持 GET' });
      return;
    }

    if (pathname === statusPath) {
      const now = Date.now();
      const addr = server.address();
      sendJson(res, 200, {
        service: 'odysseus-proxy',
        state,
        startedAt,
        uptimeMs: now - startedAt,
        listen: addr ? `${addr.address}:${addr.port}` : null,
        inFlight,
        openConnections: sockets.size,
        targetCount: registry.size(),
        targets: registry.snapshot(now),
      });
      return;
    }

    if (pathname === healthPath) {
      const ok = state === STATE_READY;
      sendJson(res, ok ? 200 : 503, { ok, state });
      return;
    }

    sendJson(res, 404, {
      error: 'not_found',
      message: '可用管理接口: /status, /health',
    });
  }

  server.on('request', (req, res) => {
    inFlight += 1;
    res.on('close', () => {
      inFlight -= 1;
      if (req.socket._odysseusActive > 0) req.socket._odysseusActive -= 1;
    });
    req.socket._odysseusActive += 1;

    if (state === STATE_SHUTTING_DOWN || state === STATE_CLOSED) {
      sendJson(
        res,
        503,
        { error: 'shutting_down', message: '代理正在停机，请稍后重试', state },
        { 'Retry-After': '5', Connection: 'close' }
      );
      res.on('finish', () => req.socket.destroy());
      return;
    }

    if (isAdminUrl(req.url)) {
      handleAdmin(req, res);
      return;
    }

    const matched = router.resolve(req);
    if (!matched) {
      sendJson(res, 404, {
        error: 'no_route',
        message: `没有匹配的路由: ${req.method} ${req.url}`,
      });
      return;
    }
    if (matched.error) {
      sendJson(res, 400, { error: 'bad_target', message: matched.error });
      return;
    }

    forwardHttp({
      req,
      res,
      target: matched.target,
      forwardPath: matched.forwardPath,
      registry,
      config,
      logger,
    });
  });

  server.on('upgrade', (req, socket, head) => {
    inFlight += 1;
    socket.once('close', () => {
      inFlight -= 1;
    });

    if (state === STATE_SHUTTING_DOWN || state === STATE_CLOSED) {
      writeRawResponse(
        socket,
        503,
        'Service Unavailable',
        { error: 'shutting_down', message: '代理正在停机，请稍后重试', state },
        { 'Retry-After': '5' }
      );
      return;
    }

    const matched = router.resolve(req);
    if (!matched) {
      writeRawResponse(socket, 404, 'Not Found', {
        error: 'no_route',
        message: `没有匹配的路由: ${req.method} ${req.url}`,
      });
      return;
    }
    if (matched.error) {
      writeRawResponse(socket, 400, 'Bad Request', {
        error: 'bad_target',
        message: matched.error,
      });
      return;
    }

    handleUpgrade({
      req,
      socket,
      head,
      target: matched.target,
      forwardPath: matched.forwardPath,
      registry,
      config,
      logger,
    });
  });

  function start() {
    return new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(config.listen.port, config.listen.host, () => {
        state = STATE_READY;
        const addr = server.address();
        logger.info(
          `odysseus-proxy listening on http://${addr.address}:${addr.port}`,
          {
            routes: config.routes.length,
            admin: `http://${addr.address}:${addr.port}${config.adminPath}/status`,
          }
        );
        resolve();
      });
    });
  }

  async function shutdown() {
    if (shutdownPromise) return shutdownPromise;
    if (state === STATE_CLOSED) return undefined;

    shutdownPromise = (async () => {
      state = STATE_SHUTTING_DOWN;
      const drainMs = config.shutdown.drainMs;
      logger.warn('shutdown initiated; stop accepting new connections and drain', {
        drainMs,
        inFlight,
      });

      // Stop accepting new TCP connections immediately.
      server.close();

      // Close idle keep-alive sockets so their clients reconnect elsewhere;
      // sockets with in-flight requests are left to drain.
      for (const sock of sockets) {
        if (!sock._odysseusActive) sock.destroy();
      }

      const deadline = Date.now() + drainMs;
      while (inFlight > 0 && Date.now() < deadline) {
        await sleep(50);
      }

      if (inFlight > 0) {
        logger.warn('drain timeout elapsed, force closing remaining connections', {
          inFlight,
        });
      }
      for (const sock of sockets) {
        sock.destroy();
      }

      registry.close();

      if (server.listening) {
        await once(server, 'close');
      }
      state = STATE_CLOSED;
      logger.info('shutdown complete');
      return undefined;
    })();

    return shutdownPromise;
  }

  return {
    start,
    shutdown,
    address: () => server.address(),
    get state() {
      return state;
    },
    get inFlight() {
      return inFlight;
    },
    server,
    registry,
    logger,
    config,
  };
}

module.exports = { createProxyServer };
