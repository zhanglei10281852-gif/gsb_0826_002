'use strict';

const LOOPBACK_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '[::1]', '0.0.0.0']);

function hostMatches(configuredHost, headerHost) {
  if (!configuredHost) return true;
  if (!headerHost) return false;
  const h = String(headerHost).toLowerCase();
  return h === configuredHost || h.startsWith(configuredHost + ':');
}

function pathMatches(prefix, pathname) {
  const p = prefix.endsWith('/') && prefix.length > 1 ? prefix.slice(0, -1) : prefix;
  if (pathname === p) return true;
  return pathname.startsWith(p === '/' ? '/' : p + '/');
}

function parseDynamicToken(token, route) {
  const m = /^([a-zA-Z0-9._-]+|\[[a-zA-Z0-9:]+\]):(\d{1,5})$/.exec(token);
  if (!m) {
    return { error: `动态目标 "${token}" 格式非法，应为 host:port` };
  }
  let hostname = m[1];
  if (hostname.startsWith('[') && hostname.endsWith(']')) {
    hostname = hostname.slice(1, -1);
  }
  const port = Number(m[2]);
  if (port < 1 || port > 65535) {
    return { error: `动态目标 "${token}" 端口超出范围` };
  }
  if (route.loopbackOnly && !LOOPBACK_HOSTS.has(hostname.toLowerCase())) {
    return { error: `动态目标 "${token}" 不在允许的回环地址范围内` };
  }
  return {
    target: {
      protocol: 'http:',
      hostname,
      port,
      origin: `http://${hostname}:${port}`,
    },
  };
}

function createRouter(routes) {
  return {
    resolve(req) {
      const headerHost = req.headers.host || '';
      const urlPath = req.url.split('?')[0];
      const query = req.url.includes('?') ? req.url.slice(req.url.indexOf('?')) : '';

      for (const route of routes) {
        if (!hostMatches(route.host, headerHost)) continue;
        if (!pathMatches(route.pathPrefix, urlPath)) continue;

        if (route.type === 'static') {
          let forwardPath = req.url;
          if (route.stripPrefix) {
            const stripped = urlPath.slice(route.pathPrefix.length) || '/';
            forwardPath = (stripped.startsWith('/') ? stripped : '/' + stripped) + query;
          }
          return {
            route,
            target: { ...route.target },
            forwardPath,
            dynamic: false,
          };
        }

        // dynamic route: <prefix><host:port></path...>
        const rest = urlPath.slice(route.pathPrefix.length);
        const slash = rest.indexOf('/');
        const token = slash === -1 ? rest : rest.slice(0, slash);
        const tail = slash === -1 ? '' : rest.slice(slash);
        const parsed = parseDynamicToken(decodeURIComponent(token), route);
        if (parsed.error) {
          return { error: parsed.error, route };
        }
        return {
          route,
          target: parsed.target,
          forwardPath: (tail || '/') + query,
          dynamic: true,
        };
      }
      return null;
    },
  };
}

module.exports = { createRouter, hostMatches, pathMatches, parseDynamicToken };
