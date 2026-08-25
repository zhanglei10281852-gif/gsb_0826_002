'use strict';

/**
 * Routing: pick a route by host/path, then resolve a concrete upstream target.
 *
 * Static routes carry a fixed `target` URL. Dynamic routes carry a `resolve`
 * spec that derives the target origin at request time from the incoming
 * request (a header value, a leading path segment, or a query parameter).
 * This models the two cases in the spec: match-by-host/path, and
 * resolve-target-at-runtime.
 */

function normalizePrefix(p) {
  if (!p) return '';
  return p.endsWith('/') && p.length > 1 ? p.slice(0, -1) : p;
}

function hostMatches(pattern, host) {
  if (!pattern) return true; // no host constraint
  if (!host) return false;
  const h = host.toLowerCase();
  const pat = pattern.toLowerCase();
  if (pat.startsWith('*.')) {
    const suffix = pat.slice(1); // ".example.com"
    return h.endsWith(suffix) && h.length > suffix.length;
  }
  return h === pat;
}

function pathMatches(prefix, pathname) {
  if (!prefix || prefix === '/') return true; // root prefix matches everything
  const norm = normalizePrefix(prefix);
  return pathname === norm || pathname.startsWith(norm + '/');
}

class Router {
  constructor(routes = [], logger) {
    this.routes = routes;
    this.logger = logger;
  }

  /** Extract host without port. */
  static hostname(hostHeader) {
    if (!hostHeader) return '';
    const idx = hostHeader.indexOf(':');
    return idx === -1 ? hostHeader : hostHeader.slice(0, idx);
  }

  /**
   * Match a request to a route.
   * @returns route object or null.
   */
  match(hostHeader, pathname) {
    const host = Router.hostname(hostHeader);
    for (const route of this.routes) {
      const m = route.match || {};
      if (!hostMatches(m.host, host)) continue;
      if (!pathMatches(m.pathPrefix, pathname)) continue;
      return route;
    }
    return null;
  }

  /**
   * Resolve the concrete target origin for a matched route.
   * @returns { targetUrl, error? } where targetUrl is a URL origin string like
   *          "http://127.0.0.1:9001". Returns { error } if resolution fails.
   */
  resolve(route, { headers, pathname, search }) {
    if (typeof route.target === 'string' && route.target.length > 0) {
      // Normalize to origin; the proxy forwards the client's own path/query.
      try {
        return { targetUrl: new URL(route.target).origin };
      } catch {
        return { error: `route ${route.id} has invalid target ${route.target}` };
      }
    }
    const spec = route.resolve || {};
    let raw;
    if (spec.kind === 'header') {
      raw = headers[String(spec.name || '').toLowerCase()];
    } else if (spec.kind === 'pathSegment') {
      // Take the segment at the configured index (after the matched prefix).
      const prefix = normalizePrefix((route.match && route.match.pathPrefix) || '');
      let rest = pathname;
      if (prefix && rest.startsWith(prefix)) rest = rest.slice(prefix.length);
      const segs = rest.split('/').filter(Boolean);
      const idx = spec.index ?? 0;
      raw = segs[idx];
    } else if (spec.kind === 'query') {
      const sp = new URLSearchParams(search || '');
      raw = sp.get(spec.name);
    }

    if (!raw) {
      return { error: `could not resolve target for route ${route.id} (kind=${spec.kind})` };
    }

    // Optional mapping from resolved token to a full origin.
    let origin = raw;
    if (spec.map && typeof spec.map === 'object') {
      origin = spec.map[raw];
      if (!origin) {
        return { error: `resolved token "${raw}" not present in route ${route.id} map` };
      }
    } else if (spec.template) {
      // e.g. "http://127.0.0.1:{value}" or "http://{value}:9000"
      origin = spec.template.replace('{value}', raw);
    }

    try {
      const u = new URL(origin);
      return { targetUrl: u.origin };
    } catch {
      return { error: `resolved origin "${origin}" is not a valid URL (route ${route.id})` };
    }
  }
}

module.exports = { Router, hostMatches, pathMatches, normalizePrefix };
