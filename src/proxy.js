'use strict';

const http = require('http');
const https = require('https');

const REQUEST_HEADER_STRIP = new Set([
  'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
  'te', 'trailer', 'trailers', 'transfer-encoding', 'upgrade', 'expect',
  'host', 'x-forwarded-for', 'x-forwarded-host', 'x-forwarded-proto',
  'x-forwarded-port', 'x-forwarded-prefix', 'via',
]);

const RESPONSE_HEADER_STRIP = new Set([
  'connection', 'keep-alive', 'transfer-encoding', 'upgrade',
  'proxy-authenticate', 'proxy-authorization', 'trailer', 'trailers', 'te',
]);

const TIMEOUT_CODES = new Set(['ECONNECTTIMEOUT', 'EUPSTREAMTIMEOUT', 'ETIMEDOUT']);

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function readBodyBuffer(req, expectedLength) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let len = 0;
    const onData = (c) => {
      len += c.length;
      if (len <= expectedLength) chunks.push(c);
    };
    const onAborted = () => {
      cleanup();
      reject(Object.assign(new Error('client aborted while sending request body'), {
        code: 'ECLIENTABORT',
      }));
    };
    const onError = (err) => {
      cleanup();
      reject(err);
    };
    const onEnd = () => {
      cleanup();
      resolve(Buffer.concat(chunks));
    };
    function cleanup() {
      req.removeListener('data', onData);
      req.removeListener('end', onEnd);
      req.removeListener('aborted', onAborted);
      req.removeListener('error', onError);
    }
    req.on('data', onData);
    req.on('end', onEnd);
    req.on('aborted', onAborted);
    req.on('error', onError);
  });
}

function buildRequestHeaders(req, target, bodyBuffer) {
  const headers = {};
  for (const [key, value] of Object.entries(req.headers)) {
    if (REQUEST_HEADER_STRIP.has(key)) continue;
    headers[key] = value;
  }
  headers.host = `${target.hostname}:${target.port}`;
  headers['x-forwarded-for'] = req.socket.remoteAddress || '';
  headers['x-forwarded-host'] = req.headers.host || '';
  headers['x-forwarded-proto'] = req.socket.encrypted ? 'https' : 'http';
  headers.via = '1.1 odysseus';
  if (bodyBuffer) {
    headers['content-length'] = String(bodyBuffer.length);
  }
  return headers;
}

function buildResponseHeaders(upstreamHeaders) {
  const headers = {};
  for (const [key, value] of Object.entries(upstreamHeaders)) {
    if (RESPONSE_HEADER_STRIP.has(key)) continue;
    headers[key] = value;
  }
  return headers;
}

function sendJson(res, status, payload, extraHeaders) {
  if (res.headersSent || res.destroyed) return;
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    connection: 'close',
    ...(extraHeaders || {}),
  });
  res.end(body);
}

function sendCircuitOpen(res, target, decision) {
  const retryAfterSec = Math.max(1, Math.ceil(decision.retryAfterMs / 1000));
  sendJson(
    res,
    503,
    {
      error: 'upstream_circuit_open',
      message: `目标 ${target.origin} 处于熔断隔离状态，请稍后重试`,
      target: target.origin,
      state: decision.state,
      retryAfterMs: decision.retryAfterMs,
      retryAfterSec,
    },
    { 'retry-after': String(retryAfterSec) }
  );
}

function sendUpstreamError(res, target, err) {
  const isTimeout = TIMEOUT_CODES.has(err.code);
  sendJson(res, isTimeout ? 504 : 502, {
    error: isTimeout ? 'gateway_timeout' : 'bad_gateway',
    message: err.message || 'upstream request failed',
    target: target.origin,
    code: err.code || 'UNKNOWN',
  });
}

function runAttempt(params) {
  const {
    req, res, target, forwardPath, breaker, config, logger,
    bodyBuffer, streamBody, attempt,
  } = params;

  return new Promise((resolve, reject) => {
    let settled = false;
    let connectTimer = null;

    const client = target.protocol === 'https:' ? https : http;
    const uReq = client.request({
      hostname: target.hostname,
      port: target.port,
      method: req.method,
      path: forwardPath,
      headers: buildRequestHeaders(req, target, bodyBuffer),
    });

    const settle = (success) => {
      if (settled) return;
      settled = true;
      if (connectTimer) clearTimeout(connectTimer);
      breaker.end(success);
    };

    const failWith = (err) => {
      settle(false);
      if (streamBody) {
        // Stop feeding the (now dead) upstream so subsequent write errors
        // cannot tear down the client socket before we reply 502/504. The
        // retry loop drains any remaining body instead.
        try { req.unpipe(uReq); } catch { /* noop */ }
      }
      try { uReq.destroy(); } catch { /* noop */ }
      reject(err);
    };

    uReq.on('socket', (sock) => {
      connectTimer = setTimeout(() => {
        sock.destroy(Object.assign(new Error(`upstream connect timeout (${config.timeouts.connectMs}ms)`), {
          code: 'ECONNECTTIMEOUT',
        }));
      }, config.timeouts.connectMs);
      const clearConnect = () => {
        if (connectTimer) {
          clearTimeout(connectTimer);
          connectTimer = null;
        }
      };
      sock.once('connect', clearConnect);
      sock.once('secureConnect', clearConnect);

      // Inactivity timeout: governs time-to-headers before the response
      // starts and idle gaps between streamed bytes afterwards.
      sock.setTimeout(config.timeouts.headersMs);
      sock.on('timeout', () => {
        sock.destroy(Object.assign(new Error('upstream timed out waiting for data'), {
          code: 'EUPSTREAMTIMEOUT',
        }));
      });
      uReq.once('response', () => {
        sock.setTimeout(config.timeouts.idleMs);
      });
    });

    uReq.on('error', (err) => {
      if (settled) {
        // Post-settlement transport error: only tear down if the response
        // has already started streaming to the client. Otherwise the retry
        // loop is still in charge of producing the final response.
        if (res.headersSent) {
          breaker.noteFailure();
          if (!res.writableFinished) res.destroy(err);
        }
        return;
      }
      failWith(err);
    });

    uReq.on('response', (uRes) => {
      const status = uRes.statusCode || 0;
      settle(status < 500);

      if (res.destroyed || res.headersSent) {
        uRes.resume();
        uRes.destroy();
        resolve();
        return;
      }

      logger.debug('upstream response', {
        target: target.origin, attempt, status,
      });

      res.writeHead(status, buildResponseHeaders(uRes.headers));

      // Stream the response body straight through; never buffer it wholesale.
      uRes.on('error', () => {
        breaker.noteFailure();
        if (!res.writableFinished) res.destroy();
      });
      uRes.on('aborted', () => {
        breaker.noteFailure();
        if (!res.writableFinished) res.destroy();
      });
      res.on('close', () => {
        // Caller went away (or finished): release the upstream immediately.
        if (!res.writableFinished && !uRes.destroyed) {
          uRes.destroy();
          try { uReq.destroy(); } catch { /* noop */ }
        }
      });

      uRes.pipe(res);
      resolve();
    });

    const abortUpstream = () => {
      if (settled) return;
      uReq.destroy(Object.assign(new Error('client cancelled the request'), {
        code: 'ECLIENTABORT',
      }));
    };
    req.once('aborted', abortUpstream);
    res.once('close', () => {
      if (!res.writableFinished) abortUpstream();
    });

    if (bodyBuffer) {
      uReq.end(bodyBuffer);
    } else if (streamBody) {
      // Stream the request body straight through as well; this is also why
      // the attempt cannot be replayed.
      req.pipe(uReq);
      req.on('error', () => abortUpstream());
    } else {
      uReq.end();
    }
  });
}

async function forwardHttp(ctx) {
  const { req, res, target, forwardPath, registry, config, logger } = ctx;
  const breaker = registry.get(target.origin);
  const retryCfg = config.retry;
  const method = req.method.toUpperCase();
  const methodRetryable = retryCfg.methods.includes(method);

  const clRaw = req.headers['content-length'];
  const cl = clRaw !== undefined ? parseInt(clRaw, 10) : NaN;
  const chunked = /chunked/i.test(req.headers['transfer-encoding'] || '');
  const hasBody = chunked || (Number.isInteger(cl) && cl > 0);

  // A request body can only be replayed when it is fully known ahead of time
  // and small enough to buffer; large or chunked bodies are streamed and the
  // attempt is never retried.
  let bodyBuffer = null;
  let bodyReplayable = !hasBody;
  if (hasBody && Number.isInteger(cl) && cl > 0 && cl <= retryCfg.maxBodyBufferBytes) {
    try {
      bodyBuffer = await readBodyBuffer(req, cl);
      bodyReplayable = true;
    } catch (err) {
      if (err.code === 'ECLIENTABORT' || res.destroyed) return;
      sendJson(res, 400, { error: 'bad_request', message: err.message });
      return;
    }
  }

  const replayable = methodRetryable && bodyReplayable;
  const maxAttempts = replayable ? Math.max(1, retryCfg.maxAttempts) : 1;

  let lastErr = null;
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    if (res.destroyed || res.writableEnded) return;

    const decision = breaker.begin();
    if (!decision.allowed) {
      logger.warn('circuit open, fast rejecting', {
        target: target.origin, state: decision.state, retryAfterMs: decision.retryAfterMs,
      });
      sendCircuitOpen(res, target, decision);
      return;
    }

    try {
      await runAttempt({
        req, res, target, forwardPath, breaker, config, logger,
        bodyBuffer,
        streamBody: hasBody && !bodyBuffer,
        attempt,
      });
      return;
    } catch (err) {
      lastErr = err;
      if (res.destroyed || res.headersSent) return;
      const clientGone = err.code === 'ECLIENTABORT';
      const canRetry = replayable && !clientGone && attempt < maxAttempts;
      logger.warn('upstream attempt failed', {
        target: target.origin, attempt, code: err.code, retry: canRetry,
      });
      if (!canRetry) {
        if (!clientGone) {
          sendUpstreamError(res, target, err);
          // A half-uploaded streaming body cannot be replayed or resumed;
          // drain whatever the client already has in flight, then close the
          // connection gracefully so the 502/504 is actually delivered
          // instead of an immediate RST.
          if (hasBody && !bodyBuffer && !req.complete) {
            try { req.resume(); } catch { /* noop */ }
            req.once('end', () => {
              try { req.socket.end(); } catch { /* noop */ }
            });
            res.on('close', () => {
              if (!res.writableFinished) {
                try { req.socket.destroy(); } catch { /* noop */ }
              }
            });
          }
        }
        return;
      }
      await sleep(50 * attempt);
    }
  }

  if (!res.headersSent && !res.destroyed && lastErr) {
    sendUpstreamError(res, target, lastErr);
  }
}

module.exports = { forwardHttp, sendJson };
