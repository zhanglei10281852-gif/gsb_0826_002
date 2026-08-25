'use strict';

const net = require('net');
const tls = require('tls');

const UPGRADE_HEADER_STRIP = new Set([
  'host', 'connection', 'upgrade', 'transfer-encoding', 'expect',
  'proxy-authenticate', 'proxy-authorization',
  'x-forwarded-for', 'x-forwarded-host', 'x-forwarded-proto', 'via',
]);

function buildUpgradeRequest(req, target, forwardPath) {
  const lines = [`${req.method} ${forwardPath} HTTP/1.1`];
  lines.push(`Host: ${target.hostname}:${target.port}`);
  for (const [key, value] of Object.entries(req.headers)) {
    if (UPGRADE_HEADER_STRIP.has(key.toLowerCase())) continue;
    if (Array.isArray(value)) {
      for (const v of value) lines.push(`${key}: ${v}`);
    } else {
      lines.push(`${key}: ${value}`);
    }
  }
  lines.push('Connection: Upgrade');
  lines.push(`Upgrade: ${req.headers.upgrade || 'websocket'}`);
  lines.push(`X-Forwarded-For: ${req.socket.remoteAddress || ''}`);
  lines.push(`X-Forwarded-Host: ${req.headers.host || ''}`);
  lines.push('X-Forwarded-Proto: http');
  lines.push('Via: 1.1 odysseus');
  lines.push('', '');
  return lines.join('\r\n');
}

function writeRawResponse(socket, status, statusText, payload, extraHeaders) {
  if (socket.destroyed || socket.writableEnded) return;
  const body = Buffer.from(JSON.stringify(payload), 'utf8');
  const headerLines = [
    `HTTP/1.1 ${status} ${statusText}`,
    'Content-Type: application/json; charset=utf-8',
    `Content-Length: ${body.length}`,
    'Connection: close',
  ];
  for (const [key, value] of Object.entries(extraHeaders || {})) {
    headerLines.push(`${key}: ${value}`);
  }
  headerLines.push('', '');
  const head = Buffer.from(headerLines.join('\r\n'), 'latin1');
  socket.write(Buffer.concat([head, body]));
  socket.end();
}

function rejectUpgrade(socket, target, decision) {
  const retryAfterSec = Math.max(1, Math.ceil(decision.retryAfterMs / 1000));
  writeRawResponse(
    socket,
    503,
    'Service Unavailable',
    {
      error: 'upstream_circuit_open',
      message: `目标 ${target.origin} 处于熔断隔离状态，请稍后重试`,
      target: target.origin,
      state: decision.state,
      retryAfterMs: decision.retryAfterMs,
      retryAfterSec,
    },
    { 'Retry-After': String(retryAfterSec) }
  );
}

function handleUpgrade(params) {
  const {
    req, socket: clientSocket, head, target, forwardPath,
    registry, config, logger,
  } = params;

  const breaker = registry.get(target.origin);
  const decision = breaker.begin();
  if (!decision.allowed) {
    logger.warn('websocket upgrade rejected by circuit breaker', {
      target: target.origin, state: decision.state,
    });
    rejectUpgrade(clientSocket, target, decision);
    return;
  }

  let settled = false;
  let handshook = false;
  const chunks = [];

  const settle = (success) => {
    if (settled) return;
    settled = true;
    breaker.end(success);
  };

  const isTls = target.protocol === 'https:';
  const up = isTls
    ? tls.connect({ host: target.hostname, port: target.port, servername: target.hostname })
    : net.connect({ host: target.hostname, port: target.port });

  let connectTimer = setTimeout(() => {
    up.destroy(Object.assign(new Error('upstream connect timeout'), {
      code: 'ECONNECTTIMEOUT',
    }));
  }, config.timeouts.connectMs);

  up.setTimeout(config.timeouts.headersMs);
  up.on('timeout', () => {
    logger.warn('websocket upstream socket timeout', {
      target: target.origin,
      handshook,
      inactivityMs: handshook ? config.timeouts.idleMs : config.timeouts.headersMs,
    });
    up.destroy(Object.assign(
      new Error(handshook ? 'upstream idle timeout' : 'upstream handshake timeout'),
      { code: 'EUPSTREAMTIMEOUT' }
    ));
  });

  const failHandshake = (err) => {
    settle(false);
    logger.warn('websocket upstream handshake failed', {
      target: target.origin, error: err.message, code: err.code,
    });
    if (!handshook && !clientSocket.destroyed) {
      const isTimeout = err.code === 'ECONNECTTIMEOUT' || err.code === 'EUPSTREAMTIMEOUT';
      writeRawResponse(
        clientSocket,
        isTimeout ? 504 : 502,
        isTimeout ? 'Gateway Timeout' : 'Bad Gateway',
        {
          error: isTimeout ? 'gateway_timeout' : 'bad_gateway',
          message: err.message,
          target: target.origin,
          code: err.code || 'UNKNOWN',
        }
      );
    }
    try { up.destroy(); } catch { /* noop */ }
  };

  const onConnect = () => {
    if (connectTimer) {
      clearTimeout(connectTimer);
      connectTimer = null;
    }
    up.write(buildUpgradeRequest(req, target, forwardPath));
    if (head && head.length) up.write(head);
    // Client frames (including any data already buffered after the
    // Upgrade request) are tunnelled straight upstream, never parsed here.
    clientSocket.pipe(up);
  };
  up.once('connect', onConnect);
  up.once('secureConnect', onConnect);

  const onData = (chunk) => {
    if (handshook) return;
    chunks.push(chunk);
    const all = Buffer.concat(chunks);
    const idx = all.indexOf('\r\n\r\n');
    if (idx === -1) return;

    handshook = true;
    const headerBlock = all.slice(0, idx + 4);
    const remainder = all.slice(idx + 4);
    const statusLine = headerBlock.toString('latin1').split('\r\n')[0];
    const m = /HTTP\/1\.[01] (\d{3})/.exec(statusLine);
    const status = m ? Number(m[1]) : 0;

    up.removeListener('data', onData);
    up.setTimeout(config.timeouts.idleMs);

    if (status === 101) {
      settle(true);
      logger.debug('websocket tunnel established', { target: target.origin });
      clientSocket.write(headerBlock);
      if (remainder.length) clientSocket.write(remainder);
      up.pipe(clientSocket);
      up.on('error', (err) => {
        logger.warn('websocket upstream transport error after handshake', {
          target: target.origin, code: err && err.code, message: err && err.message,
        });
        clientSocket.destroy();
      });
      up.on('close', () => {
        logger.debug('websocket upstream closed after handshake', { target: target.origin });
        clientSocket.end();
      });
      clientSocket.on('error', () => up.destroy());
      clientSocket.on('close', () => up.destroy());
    } else {
      // Upstream refused the upgrade: relay its HTTP response verbatim so
      // the caller sees the real status code and body.
      settle(false);
      logger.warn('websocket upgrade refused by upstream', {
        target: target.origin, status,
      });
      clientSocket.write(all);
      up.pipe(clientSocket);
      up.on('error', () => clientSocket.destroy());
      clientSocket.on('error', () => up.destroy());
      clientSocket.on('close', () => up.destroy());
    }
  };
  up.on('data', onData);

  up.on('error', (err) => {
    if (connectTimer) {
      clearTimeout(connectTimer);
      connectTimer = null;
    }
    if (!handshook) {
      failHandshake(err);
    } else if (!clientSocket.destroyed) {
      breaker.noteFailure();
      clientSocket.destroy();
    }
  });

  up.on('close', () => {
    if (connectTimer) {
      clearTimeout(connectTimer);
      connectTimer = null;
    }
    if (!handshook) {
      failHandshake(new Error('upstream closed connection during handshake'));
    }
  });

  clientSocket.on('error', () => {
    try { up.destroy(); } catch { /* noop */ }
  });
  clientSocket.on('close', () => {
    try { up.destroy(); } catch { /* noop */ }
  });
}

module.exports = { handleUpgrade, writeRawResponse };
