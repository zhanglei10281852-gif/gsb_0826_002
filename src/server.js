'use strict';

const http = require('http');
const { URL } = require('url');

const { Router } = require('./router');
const { TargetRegistry } = require('./registry');
const { ProxyEngine } = require('./proxy');
const { Logger } = require('./logger');

/**
 * ProxyServer ties together the router, per-target registry, proxy engine and
 * an admin/status server. It tracks in-flight exchanges so that shutdown can
 * drain them and release resources while preserving protocol semantics.
 */
class ProxyServer {
  constructor(config) {
    this.config = config;
    this.logger = new Logger(config.logLevel);

    this.registry = new TargetRegistry(config.registry, config.breaker);
    this.router = new Router(config.routes, this.logger);
    this.engine = new ProxyEngine({
      registry: this.registry,
      retry: config.retry,
      proxy: config.proxy,
      logger: this.logger,
    });

    this.inFlight = new Set();
    this.activeSockets = new Set();
    this.draining = false;

    this.stats = { httpRequests: 0, wsUpgrades: 0, routed: 0, unrouted: 0 };

    this.proxyHttpServer = http.createServer();
    this.adminHttpServer = http.createServer();
    this._wire();
  }

  _track(promise) {
    this.inFlight.add(promise);
    promise.finally(() => this.inFlight.delete(promise));
  }

  _wire() {
    const s = this.proxyHttpServer;

    s.on('connection', (socket) => {
      this.activeSockets.add(socket);
      socket.on('close', () => this.activeSockets.delete(socket));
    });

    s.on('request', (req, res) => {
      this.stats.httpRequests += 1;
      if (this.draining) {
        // Refuse new work during shutdown but keep the semantic contract.
        res.writeHead(503, { 'content-type': 'application/json', 'connection': 'close' });
        res.end(JSON.stringify({ error: 'server_draining' }));
        return;
      }
      const resolved = this._route(req);
      if (!resolved) {
        this.stats.unrouted += 1;
        res.writeHead(404, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'no_route' }));
        return;
      }
      if (resolved.error) {
        this.stats.unrouted += 1;
        res.writeHead(502, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'resolve_failed', message: resolved.error }));
        return;
      }
      this.stats.routed += 1;
      const p = this.engine
        .handleHttp(req, res, resolved.targetUrl)
        .catch((err) => this.logger.error('unhandled http error', { err: err && err.message }));
      this._track(p);
    });

    s.on('upgrade', (req, socket, head) => {
      this.stats.wsUpgrades += 1;
      this.activeSockets.add(socket);
      socket.on('close', () => this.activeSockets.delete(socket));

      if (this.draining) {
        socket.write('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n');
        socket.destroy();
        return;
      }
      const resolved = this._route(req);
      if (!resolved || resolved.error) {
        socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
        socket.destroy();
        return;
      }
      this.engine.handleUpgrade(req, socket, head, resolved.targetUrl);
    });

    // Admin / status server.
    this.adminHttpServer.on('request', (req, res) => this._handleAdmin(req, res));
  }

  _route(req) {
    const host = req.headers.host || '';
    let pathname = req.url;
    let search = '';
    try {
      const u = new URL(req.url, 'http://placeholder');
      pathname = u.pathname;
      search = u.search;
    } catch {
      /* keep raw */
    }
    const route = this.router.match(host, pathname);
    if (!route) return null;
    return this.router.resolve(route, { headers: req.headers, pathname, search });
  }

  _handleAdmin(req, res) {
    const u = new URL(req.url, 'http://placeholder');
    if (u.pathname === '/healthz') {
      res.writeHead(this.draining ? 503 : 200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ status: this.draining ? 'draining' : 'ok' }));
      return;
    }
    if (u.pathname === '/status') {
      const body = {
        status: this.draining ? 'draining' : 'ok',
        uptimeSec: Math.floor(process.uptime()),
        stats: this.stats,
        inFlight: this.inFlight.size,
        activeConnections: this.activeSockets.size,
        registry: this.registry.snapshot(),
        routes: this.config.routes.map((r) => ({
          id: r.id,
          match: r.match || {},
          type: r.target ? 'static' : 'dynamic',
        })),
      };
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(body, null, 2));
      return;
    }
    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'not_found' }));
  }

  async listen() {
    this.registry.startGc();
    await new Promise((resolve) =>
      this.proxyHttpServer.listen(this.config.server.port, this.config.server.host, resolve)
    );
    await new Promise((resolve) =>
      this.adminHttpServer.listen(this.config.admin.port, this.config.admin.host, resolve)
    );
    const addr = this.proxyHttpServer.address();
    const adminAddr = this.adminHttpServer.address();
    this.logger.info('proxy listening', { host: addr.address, port: addr.port });
    this.logger.info('admin listening', { host: adminAddr.address, port: adminAddr.port });
    return { proxy: addr, admin: adminAddr };
  }

  /**
   * Graceful shutdown: stop accepting new work, wait for in-flight exchanges to
   * finish (bounded by timeoutMs), then forcibly close remaining sockets.
   */
  async close({ timeoutMs = 10000 } = {}) {
    this.draining = true;
    this.registry.stopGc();
    this.logger.info('draining', { inFlight: this.inFlight.size });

    // Stop accepting new connections.
    this.proxyHttpServer.close();
    this.adminHttpServer.close();

    const deadline = Date.now() + timeoutMs;
    while (this.inFlight.size > 0 && Date.now() < deadline) {
      await Promise.race([
        Promise.allSettled([...this.inFlight]),
        new Promise((r) => setTimeout(r, 100)),
      ]);
    }

    // Force-close whatever is left.
    for (const socket of this.activeSockets) {
      if (!socket.destroyed) socket.destroy();
    }
    this.activeSockets.clear();

    await Promise.allSettled([
      new Promise((r) => this.proxyHttpServer.close(r)),
      new Promise((r) => this.adminHttpServer.close(r)),
    ]);
    this.logger.info('shutdown complete');
  }
}

module.exports = { ProxyServer };
