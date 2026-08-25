'use strict';

const fs = require('fs');
const path = require('path');
const { URL } = require('url');

const DEFAULTS = {
  listen: { host: '0.0.0.0', port: 8080 },
  adminPath: '/_proxy',
  routes: [],
  circuitBreaker: {
    failureThreshold: 5,
    openCooldownMs: 10000,
    idleTtlMs: 120000,
    sweepIntervalMs: 30000,
  },
  retry: {
    maxAttempts: 2,
    methods: ['GET', 'HEAD', 'OPTIONS'],
    maxBodyBufferBytes: 65536,
  },
  timeouts: {
    connectMs: 5000,
    headersMs: 15000,
    idleMs: 60000,
  },
  shutdown: {
    drainMs: 10000,
  },
  logLevel: 'info',
};

function isPlainObject(v) {
  return v !== null && typeof v === 'object' && !Array.isArray(v);
}

function mergeDefaults(base, override) {
  if (Array.isArray(base)) return Array.isArray(override) ? override.slice() : base.slice();
  if (isPlainObject(base)) {
    const out = {};
    for (const key of Object.keys(base)) out[key] = base[key];
    if (isPlainObject(override)) {
      for (const key of Object.keys(override)) out[key] = mergeDefaults(base[key], override[key]);
    }
    return out;
  }
  return override === undefined ? base : override;
}

function parseListen(value, errors) {
  if (typeof value === 'string') {
    const m = /^(.*):(\d+)$/.exec(value);
    if (!m) {
      errors.push(`listen 字符串格式应为 "[host:]port"，收到 "${value}"`);
      return { host: '0.0.0.0', port: 8080 };
    }
    return { host: m[1] || '0.0.0.0', port: Number(m[2]) };
  }
  if (isPlainObject(value)) {
    return { host: value.host || '0.0.0.0', port: Number(value.port) };
  }
  errors.push('listen 必须是字符串或 {host, port} 对象');
  return { host: '0.0.0.0', port: 8080 };
}

function validateTarget(target, routeDesc, errors) {
  // 已规范化的目标对象直接使用（配置可被重复校验）
  if (isPlainObject(target) && target.origin && target.hostname && target.port) {
    return {
      protocol: target.protocol,
      hostname: target.hostname,
      port: Number(target.port),
      origin: target.origin,
    };
  }
  let url;
  try {
    url = new URL(target);
  } catch {
    errors.push(`路由 ${routeDesc} 的 target "${target}" 不是合法 URL`);
    return null;
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    errors.push(`路由 ${routeDesc} 的 target 仅支持 http/https 协议，收到 "${url.protocol}"`);
    return null;
  }
  if (!url.hostname || !url.port) {
    errors.push(`路由 ${routeDesc} 的 target 必须显式指定主机和端口，收到 "${target}"`);
    return null;
  }
  return {
    protocol: url.protocol,
    hostname: url.hostname,
    port: Number(url.port),
    origin: `${url.protocol}//${url.host}`,
  };
}

function validateRoute(route, index, errors) {
  const where = `#${index}`;
  if (!isPlainObject(route)) {
    errors.push(`路由 ${where} 必须是对象`);
    return null;
  }
  const type = route.type || 'static';
  if (type !== 'static' && type !== 'dynamic') {
    errors.push(`路由 ${where} 的 type 仅支持 "static" 或 "dynamic"，收到 "${type}"`);
    return null;
  }
  if (typeof route.pathPrefix !== 'string' || !route.pathPrefix.startsWith('/')) {
    errors.push(`路由 ${where} 的 pathPrefix 必须是以 "/" 开头的字符串`);
    return null;
  }
  if (type === 'static') {
    if (!route.target) {
      errors.push(`静态路由 ${where} 缺少 target`);
      return null;
    }
    const target = validateTarget(route.target, where, errors);
    if (!target) return null;
    return {
      type: 'static',
      host: route.host ? String(route.host).toLowerCase() : null,
      pathPrefix: route.pathPrefix,
      stripPrefix: route.stripPrefix === true,
      target,
    };
  }
  return {
    type: 'dynamic',
    host: route.host ? String(route.host).toLowerCase() : null,
    pathPrefix: route.pathPrefix,
    loopbackOnly: route.loopbackOnly !== false,
  };
}

function positiveInt(value, name, errors, fallback) {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0 || !Number.isInteger(n)) {
    errors.push(`${name} 必须是正整数，收到 ${JSON.stringify(value)}`);
    return fallback;
  }
  return n;
}

function validateConfig(raw, sourceFile) {
  const errors = [];
  const cfg = mergeDefaults(DEFAULTS, isPlainObject(raw) ? raw : {});

  const listen = parseListen(cfg.listen, errors);
  if (!Number.isInteger(listen.port) || listen.port < 0 || listen.port > 65535) {
    errors.push(`listen.port 必须是 0-65535 的整数，收到 ${listen.port}`);
  }
  cfg.listen = listen;

  if (typeof cfg.adminPath !== 'string' || !cfg.adminPath.startsWith('/')) {
    errors.push(`adminPath 必须是以 "/" 开头的字符串，收到 ${JSON.stringify(cfg.adminPath)}`);
    cfg.adminPath = '/_proxy';
  }

  if (!Array.isArray(cfg.routes)) {
    errors.push('routes 必须是数组');
    cfg.routes = [];
  }
  cfg.routes = cfg.routes
    .map((r, i) => validateRoute(r, i, errors))
    .filter(Boolean);

  const cb = cfg.circuitBreaker;
  cb.failureThreshold = positiveInt(cb.failureThreshold, 'circuitBreaker.failureThreshold', errors, 5);
  cb.openCooldownMs = positiveInt(cb.openCooldownMs, 'circuitBreaker.openCooldownMs', errors, 10000);
  cb.idleTtlMs = positiveInt(cb.idleTtlMs, 'circuitBreaker.idleTtlMs', errors, 120000);
  cb.sweepIntervalMs = positiveInt(cb.sweepIntervalMs, 'circuitBreaker.sweepIntervalMs', errors, 30000);

  const rt = cfg.retry;
  rt.maxAttempts = positiveInt(rt.maxAttempts, 'retry.maxAttempts', errors, 2);
  rt.maxBodyBufferBytes = positiveInt(rt.maxBodyBufferBytes, 'retry.maxBodyBufferBytes', errors, 65536);
  if (!Array.isArray(rt.methods) || rt.methods.length === 0) {
    errors.push('retry.methods 必须是非空数组');
    rt.methods = ['GET', 'HEAD', 'OPTIONS'];
  }
  rt.methods = rt.methods.map((m) => String(m).toUpperCase());

  const to = cfg.timeouts;
  to.connectMs = positiveInt(to.connectMs, 'timeouts.connectMs', errors, 5000);
  to.headersMs = positiveInt(to.headersMs, 'timeouts.headersMs', errors, 15000);
  to.idleMs = positiveInt(to.idleMs, 'timeouts.idleMs', errors, 60000);
  cfg.shutdown.drainMs = positiveInt(cfg.shutdown.drainMs, 'shutdown.drainMs', errors, 10000);

  if (!['error', 'warn', 'info', 'debug'].includes(cfg.logLevel)) {
    errors.push(`logLevel 必须是 error/warn/info/debug 之一，收到 ${JSON.stringify(cfg.logLevel)}`);
    cfg.logLevel = 'info';
  }

  if (errors.length > 0) {
    const err = new Error(
      `配置文件 ${sourceFile} 校验失败：\n  - ${errors.join('\n  - ')}`
    );
    err.code = 'EINVALIDCONFIG';
    throw err;
  }
  cfg.__source = sourceFile;
  return cfg;
}

function loadConfig(file) {
  const abs = path.resolve(file);
  let raw;
  try {
    raw = fs.readFileSync(abs, 'utf8');
  } catch (e) {
    const err = new Error(`无法读取配置文件 ${abs}: ${e.message}`);
    err.code = 'ECONFIGREAD';
    throw err;
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch (e) {
    const err = new Error(`配置文件 ${abs} 不是合法 JSON: ${e.message}`);
    err.code = 'ECONFIGPARSE';
    throw err;
  }
  return validateConfig(parsed, abs);
}

module.exports = { loadConfig, validateConfig, DEFAULTS };
