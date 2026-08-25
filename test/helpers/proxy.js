'use strict';

const { createProxyServer } = require('../../src/server');

function baseConfig(routes, overrides = {}) {
  return {
    listen: { host: '127.0.0.1', port: 0 },
    adminPath: '/_proxy',
    routes,
    circuitBreaker: {
      failureThreshold: 5,
      openCooldownMs: 300,
      idleTtlMs: 2000,
      sweepIntervalMs: 100,
    },
    retry: {
      maxAttempts: 2,
      methods: ['GET', 'HEAD', 'OPTIONS'],
      maxBodyBufferBytes: 64 * 1024,
    },
    timeouts: { connectMs: 1000, headersMs: 2000, idleMs: 10000 },
    shutdown: { drainMs: 1500 },
    logLevel: process.env.DEBUG_PROXY ? 'debug' : 'error',
    ...overrides,
  };
}

async function startProxy(routes, overrides = {}) {
  const proxy = createProxyServer(baseConfig(routes, overrides));
  await proxy.start();
  return proxy;
}

function staticRoute(port, opts = {}) {
  return {
    type: 'static',
    pathPrefix: opts.pathPrefix || '/',
    host: opts.host || null,
    target: `http://127.0.0.1:${port}`,
    stripPrefix: opts.stripPrefix || false,
  };
}

function dynamicRoute(opts = {}) {
  return {
    type: 'dynamic',
    pathPrefix: opts.pathPrefix || '/__up/',
    loopbackOnly: opts.loopbackOnly !== false,
  };
}

function targetKey(port) {
  return `http://127.0.0.1:${port}`;
}

module.exports = { startProxy, staticRoute, dynamicRoute, baseConfig, targetKey };
