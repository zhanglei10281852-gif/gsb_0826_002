'use strict';

const fs = require('fs');
const path = require('path');

/**
 * Configuration loading, validation, defaulting and persistence.
 *
 * The proxy is driven entirely by a JSON config file. On restart the same
 * file is read again, so configuration survives process restarts. Runtime
 * failure state (circuit breakers) is intentionally NOT persisted: a fresh
 * process should re-probe upstreams rather than inherit stale verdicts.
 */

const DEFAULTS = {
  server: { host: '127.0.0.1', port: 8080 },
  admin: { host: '127.0.0.1', port: 8081 },
  logLevel: 'info',
  breaker: {
    failureThreshold: 5, // consecutive failures before opening
    cooldownMs: 5000, // time to stay open before allowing a probe
    halfOpenMaxProbes: 1, // concurrent probes allowed while half-open
    successThreshold: 1, // successes in half-open needed to close
  },
  registry: {
    maxTargets: 1000, // hard cap on tracked targets (LRU eviction)
    idleTtlMs: 300000, // evict targets untouched for this long
    gcIntervalMs: 60000, // sweep interval
  },
  retry: {
    maxRetries: 2, // additional attempts after the first
    baseDelayMs: 50, // backoff base
    maxDelayMs: 1000,
    // Only idempotent methods without a consumed body are retryable.
    retryableMethods: ['GET', 'HEAD', 'OPTIONS', 'DELETE', 'PUT'],
  },
  proxy: {
    connectTimeoutMs: 3000, // TCP/handshake timeout per attempt
    upstreamTimeoutMs: 30000, // idle timeout waiting for upstream response
  },
  routes: [],
};

function isPlainObject(v) {
  return v !== null && typeof v === 'object' && !Array.isArray(v);
}

function deepMerge(base, override) {
  if (!isPlainObject(override)) return base;
  const out = Array.isArray(base) ? base.slice() : { ...base };
  for (const key of Object.keys(override)) {
    const b = base ? base[key] : undefined;
    const o = override[key];
    if (isPlainObject(b) && isPlainObject(o)) {
      out[key] = deepMerge(b, o);
    } else {
      out[key] = o;
    }
  }
  return out;
}

class ConfigError extends Error {}

function validateRoute(route, index) {
  if (!isPlainObject(route)) {
    throw new ConfigError(`routes[${index}] must be an object`);
  }
  if (!route.id || typeof route.id !== 'string') {
    throw new ConfigError(`routes[${index}].id is required and must be a string`);
  }
  const match = route.match || {};
  if (!isPlainObject(match)) {
    throw new ConfigError(`routes[${route.id}].match must be an object`);
  }
  if (match.host !== undefined && typeof match.host !== 'string') {
    throw new ConfigError(`routes[${route.id}].match.host must be a string`);
  }
  if (match.pathPrefix !== undefined && typeof match.pathPrefix !== 'string') {
    throw new ConfigError(`routes[${route.id}].match.pathPrefix must be a string`);
  }

  const hasStatic = typeof route.target === 'string' && route.target.length > 0;
  const hasResolver = isPlainObject(route.resolve);
  if (!hasStatic && !hasResolver) {
    throw new ConfigError(
      `routes[${route.id}] must define either "target" (static) or "resolve" (dynamic)`
    );
  }
  if (hasStatic) {
    try {
      // Validate URL shape early.
      // eslint-disable-next-line no-new
      new URL(route.target);
    } catch {
      throw new ConfigError(`routes[${route.id}].target is not a valid URL: ${route.target}`);
    }
  }
  if (hasResolver) {
    const kind = route.resolve.kind;
    const known = ['header', 'pathSegment', 'query'];
    if (!known.includes(kind)) {
      throw new ConfigError(
        `routes[${route.id}].resolve.kind must be one of ${known.join(', ')}`
      );
    }
  }
  return route;
}

function validate(cfg) {
  if (!isPlainObject(cfg)) throw new ConfigError('config root must be an object');
  const merged = deepMerge(DEFAULTS, cfg);

  for (const section of ['server', 'admin']) {
    const s = merged[section];
    if (!Number.isInteger(s.port) || s.port < 0 || s.port > 65535) {
      throw new ConfigError(`${section}.port must be an integer 0-65535`);
    }
    if (typeof s.host !== 'string') {
      throw new ConfigError(`${section}.host must be a string`);
    }
  }

  if (!Array.isArray(merged.routes)) {
    throw new ConfigError('routes must be an array');
  }
  const seen = new Set();
  merged.routes.forEach((r, i) => {
    validateRoute(r, i);
    if (seen.has(r.id)) throw new ConfigError(`duplicate route id: ${r.id}`);
    seen.add(r.id);
  });

  if (merged.breaker.failureThreshold < 1) {
    throw new ConfigError('breaker.failureThreshold must be >= 1');
  }
  if (merged.breaker.halfOpenMaxProbes < 1) {
    throw new ConfigError('breaker.halfOpenMaxProbes must be >= 1');
  }
  if (merged.registry.maxTargets < 1) {
    throw new ConfigError('registry.maxTargets must be >= 1');
  }

  return merged;
}

function loadFromFile(filePath) {
  const abs = path.resolve(filePath);
  let raw;
  try {
    raw = fs.readFileSync(abs, 'utf8');
  } catch (err) {
    throw new ConfigError(`cannot read config file ${abs}: ${err.message}`);
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    throw new ConfigError(`config file ${abs} is not valid JSON: ${err.message}`);
  }
  const cfg = validate(parsed);
  cfg._sourcePath = abs;
  return cfg;
}

module.exports = { DEFAULTS, validate, loadFromFile, deepMerge, ConfigError };
