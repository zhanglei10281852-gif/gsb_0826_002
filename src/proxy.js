'use strict';

const http = require('http');
const https = require('https');
const net = require('net');
const { URL } = require('url');

/**
 * Streaming reverse-proxy engine for HTTP and WebSocket.
 *
 * Design guarantees:
 *  - Request and response bodies are streamed (piped), never buffered whole.
 *    Large uploads/downloads flow through without accumulating in memory.
 *  - Retries are strictly bounded and only performed when it is provably safe:
 *    the method is idempotent, the request carries NO body (so nothing is
 *    re-sent), and no response bytes have been forwarded to the client yet.
 *  - Every terminal condition (client cancel, upstream timeout, connection
 *    reset, shutdown) tears down both sockets and releases the breaker slot.
 */

const HOP_BY_HOP = new Set([
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
]);

function filterHopHeaders(headers) {
  const out = {};
  for (const [k, v] of Object.entries(headers)) {
    if (HOP_BY_HOP.has(k.toLowerCase())) continue;
    out[k] = v;
  }
  return out;
}

function requestHasBody(req) {
  const cl = req.headers['content-length'];
  if (cl !== undefined && Number(cl) > 0) return true;
  const te = req.headers['transfer-encoding'];
  if (te && /chunked/i.test(te)) return true;
  return false;
}

function agentFor(protocol) {
  return protocol === 'https:' ? https : http;
}

function backoffDelay(attempt, base, max) {
  const exp = Math.min(max, base * 2 ** attempt);
  // Full jitter.
  return Math.floor(Math.random() * exp);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

class ProxyEngine {
  constructor({ registry, retry, proxy, logger }) {
    this.registry = registry;
    this.retryCfg = retry;
    this.proxyCfg = proxy;
    this.logger = logger;
  }

  /**
   * Handle a proxied HTTP request. `targetOrigin` is a concrete origin string.
   * Returns a promise that resolves when the exchange is fully done.
   */
  async handleHttp(req, res, targetOrigin) {
    const entry = this.registry.get(targetOrigin);
    const breaker = entry.breaker;

    const method = req.method.toUpperCase();
    const bodyless = !requestHasBody(req);
    const methodRetryable = this.retryCfg.retryableMethods.includes(method);
    const canRetry = methodRetryable && bodyless;

    const maxAttempts = canRetry ? this.retryCfg.maxRetries + 1 : 1;
    let lastErr = null;

    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      if (attempt > 0) {
        const delay = backoffDelay(
          attempt - 1,
          this.retryCfg.baseDelayMs,
          this.retryCfg.maxDelayMs
        );
        await sleep(delay);
        if (req.destroyed || res.writableEnded || res.destroyed) return;
      }

      const gate = breaker.tryAcquire();
      if (!gate.allowed) {
        // Fast-fail: circuit is open (or probe limit hit). Not retried locally.
        this._sendError(res, 503, 'upstream_unavailable', {
          reason: gate.reason,
          target: targetOrigin,
          retryAfterMs: gate.retryAfterMs,
        });
        return;
      }

      // Retry is only permissible on THIS attempt if the request is safe to
      // replay AND we still have attempts left AND nothing has been forwarded.
      const allowRetry = canRetry && attempt < maxAttempts - 1;

      try {
        const outcome = await this._attemptHttp(req, res, targetOrigin, gate.probe, allowRetry);

        if (outcome.ok) {
          breaker.onSuccess({ probe: gate.probe });
          return;
        }

        // Failure. Record it against this target's breaker.
        breaker.onFailure({ probe: gate.probe });
        lastErr = outcome.error || null;

        if (outcome.responded) {
          // The upstream's failure response was already forwarded transparently
          // (e.g. a 500 we could not safely retry). Nothing more to do.
          return;
        }
        if (outcome.retryable && attempt < maxAttempts - 1) {
          continue; // safe to try again against the same target
        }
        // No response forwarded and no retries left: synthesize an error.
        this._sendError(res, outcome.status || 502, outcome.code || 'bad_gateway', {
          target: targetOrigin,
          message: outcome.error && outcome.error.message,
        });
        return;
      } catch (fatal) {
        // Response already streaming or client gone: cannot retry or re-respond.
        breaker.onFailure({ probe: gate.probe });
        this.logger.debug('http exchange aborted', {
          target: targetOrigin,
          err: fatal && fatal.message,
        });
        if (!res.writableEnded) res.destroy();
        return;
      }
    }

    if (lastErr && !res.writableEnded && !res.headersSent) {
      this._sendError(res, 502, 'bad_gateway', { target: targetOrigin });
    }
  }

  /**
   * A single upstream attempt.
   *
   * Resolves with an outcome object:
   *   { ok:true }                              success (2xx/3xx/4xx forwarded)
   *   { ok:false, responded:true }             upstream failure forwarded as-is
   *   { ok:false, retryable, responded:false } failed before any bytes forwarded
   *
   * `allowRetry` tells the attempt whether the caller can retry: if true and the
   * upstream returns a failure status, the response body is discarded (not
   * forwarded) so the caller may replay safely. If false, the upstream response
   * is always forwarded transparently to preserve protocol semantics.
   *
   * Rejects (throws) only when a failure occurs AFTER response bytes have begun
   * flowing to the client — the exchange is then unrecoverable.
   */
  _attemptHttp(req, res, targetOrigin, isProbe, allowRetry) {
    return new Promise((resolve, reject) => {
      let settled = false;
      let responseStarted = false;

      const target = new URL(targetOrigin);
      const lib = agentFor(target.protocol);

      const headers = filterHopHeaders(req.headers);
      headers.host = target.host;
      // Preserve client identity for upstreams that care.
      const xff = req.socket.remoteAddress || '';
      headers['x-forwarded-for'] = req.headers['x-forwarded-for']
        ? req.headers['x-forwarded-for'] + ', ' + xff
        : xff;
      headers['x-forwarded-proto'] = 'http';

      const upstreamReq = lib.request(
        {
          protocol: target.protocol,
          hostname: target.hostname,
          port: target.port || (target.protocol === 'https:' ? 443 : 80),
          method: req.method,
          path: req.url,
          headers,
        },
        (upstreamRes) => {
          const status = upstreamRes.statusCode;
          const isFailure = status >= 500;

          if (isFailure && allowRetry) {
            // Discard the failed response body and signal a retryable failure
            // WITHOUT touching the client response.
            upstreamRes.resume(); // drain to free the socket
            cleanup();
            if (!settled) {
              settled = true;
              resolve({
                ok: false,
                retryable: true,
                responded: false,
                status,
                code: 'upstream_error',
              });
            }
            return;
          }

          // Forward the response transparently (success or unretryable failure).
          responseStarted = true;
          const respHeaders = filterHopHeaders(upstreamRes.headers);
          res.writeHead(status, respHeaders);
          upstreamRes.pipe(res);

          upstreamRes.on('end', () => {
            cleanup();
            if (!settled) {
              settled = true;
              resolve({ ok: !isFailure, responded: true, status });
            }
          });
          upstreamRes.on('error', (err) => {
            cleanup();
            res.destroy(err);
            if (!settled) {
              settled = true;
              reject(err);
            }
          });
        }
      );

      // Per-attempt connect/idle timeout.
      const timeoutMs = this.proxyCfg.upstreamTimeoutMs;
      upstreamReq.setTimeout(timeoutMs, () => {
        const err = new Error('upstream_timeout');
        err.code = 'ETIMEDOUT';
        upstreamReq.destroy(err);
      });

      const onUpstreamError = (err) => {
        cleanup();
        if (responseStarted) {
          if (!res.writableEnded) res.destroy(err);
          if (!settled) {
            settled = true;
            reject(err);
          }
          return;
        }
        if (!settled) {
          settled = true;
          const timedOut = err.code === 'ETIMEDOUT';
          resolve({
            ok: false,
            retryable: true, // failed before response; caller decides on policy
            responded: false,
            status: timedOut ? 504 : 502,
            code: timedOut ? 'gateway_timeout' : 'bad_gateway',
            error: err,
          });
        }
      };
      upstreamReq.on('error', onUpstreamError);

      // Client cancellation: tear down the upstream and stop.
      const onClientAborted = () => {
        cleanup();
        upstreamReq.destroy(new Error('client_aborted'));
        if (!settled) {
          settled = true;
          resolve({
            ok: false,
            retryable: false,
            responded: true, // client is gone; nothing to send
            status: 499,
            code: 'client_closed',
            error: new Error('client_aborted'),
          });
        }
      };
      req.on('aborted', onClientAborted);
      res.on('close', () => {
        if (!res.writableEnded) onClientAborted();
      });

      // Stream the request body upstream. Only requests WITH a body are piped;
      // bodyless requests are ended immediately. This also makes retries safe:
      // bodyless (retryable) requests never depend on re-reading a consumed
      // stream, and bodied requests are never retried in the first place.
      if (requestHasBody(req)) {
        req.pipe(upstreamReq);
        req.on('error', (err) => {
          cleanup();
          upstreamReq.destroy(err);
          if (!settled) {
            settled = true;
            resolve({
              ok: false,
              retryable: false,
              responded: true,
              status: 400,
              code: 'client_error',
              error: err,
            });
          }
        });
      } else {
        upstreamReq.end();
      }

      function cleanup() {
        req.removeListener('aborted', onClientAborted);
      }
    });
  }

  /**
   * Handle a WebSocket (or generic Upgrade) request by opening a raw TCP tunnel
   * to the upstream, replaying the handshake, and piping both directions.
   */
  handleUpgrade(req, clientSocket, head, targetOrigin) {
    const entry = this.registry.get(targetOrigin);
    const breaker = entry.breaker;

    const gate = breaker.tryAcquire();
    if (!gate.allowed) {
      this._rejectUpgrade(clientSocket, 503, 'upstream unavailable');
      return;
    }

    const target = new URL(targetOrigin);
    const port = target.port || (target.protocol === 'https:' ? 443 : 80);

    let succeeded = false;
    const finish = (ok) => {
      if (succeeded) return;
      succeeded = true;
      if (ok) breaker.onSuccess({ probe: gate.probe });
      else breaker.onFailure({ probe: gate.probe });
    };

    const upstreamSocket = net.connect(port, target.hostname);
    let established = false;

    const connectTimer = setTimeout(() => {
      upstreamSocket.destroy(new Error('connect_timeout'));
    }, this.proxyCfg.connectTimeoutMs);

    upstreamSocket.on('connect', () => {
      clearTimeout(connectTimer);
      established = true;
      // A successfully established tunnel counts as a breaker success: the
      // upstream accepted the connection. Failures after this are treated as
      // ordinary connection lifecycle events, not breaker faults.
      finish(true);

      // Rebuild and forward the upgrade handshake to the upstream.
      const headerLines = [`${req.method} ${req.url} HTTP/1.1`];
      const h = { ...req.headers, host: target.host };
      for (const [k, v] of Object.entries(h)) {
        if (Array.isArray(v)) {
          for (const item of v) headerLines.push(`${k}: ${item}`);
        } else {
          headerLines.push(`${k}: ${v}`);
        }
      }
      upstreamSocket.write(headerLines.join('\r\n') + '\r\n\r\n');
      if (head && head.length) upstreamSocket.write(head);

      // Bidirectional streaming with end propagation disabled: a raw tunnel is
      // torn down symmetrically (see teardown) rather than left half-open, so
      // neither side lingers when the other disconnects.
      upstreamSocket.pipe(clientSocket, { end: false });
      clientSocket.pipe(upstreamSocket, { end: false });
    });

    let torn = false;
    const teardown = (err, upstreamFault) => {
      if (torn) return;
      torn = true;
      clearTimeout(connectTimer);
      if (!established && upstreamFault) {
        finish(false);
        this._rejectUpgrade(clientSocket, 502, 'upstream connect failed');
      } else {
        finish(established); // established tunnels count as success
      }
      // Destroy BOTH sides so no socket is left half-open (which would keep the
      // upstream server alive and leak file descriptors).
      if (!upstreamSocket.destroyed) upstreamSocket.destroy();
      if (!clientSocket.destroyed) clientSocket.destroy();
    };

    upstreamSocket.on('error', (err) => teardown(err, true));
    clientSocket.on('error', (err) => teardown(err, false));
    // Any 'end' (peer sent FIN) or 'close' on either side tears down the tunnel.
    upstreamSocket.on('end', () => teardown(null, !established));
    clientSocket.on('end', () => teardown(null, false));
    upstreamSocket.on('close', () => teardown(null, !established));
    clientSocket.on('close', () => teardown(null, false));
  }

  _sendError(res, status, code, extra) {
    if (res.headersSent || res.writableEnded) return;
    const body = JSON.stringify({ error: code, ...extra });
    const headers = { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) };
    if (extra && extra.retryAfterMs != null) {
      headers['retry-after'] = Math.ceil(extra.retryAfterMs / 1000);
    }
    res.writeHead(status, headers);
    res.end(body);
  }

  _rejectUpgrade(socket, status, message) {
    if (socket.destroyed) return;
    const reason = { 400: 'Bad Request', 502: 'Bad Gateway', 503: 'Service Unavailable' }[status] || 'Error';
    socket.write(
      `HTTP/1.1 ${status} ${reason}\r\n` +
        'Connection: close\r\n' +
        'Content-Type: text/plain\r\n' +
        `Content-Length: ${Buffer.byteLength(message)}\r\n` +
        '\r\n' +
        message
    );
    socket.destroy();
  }
}

module.exports = { ProxyEngine, filterHopHeaders, requestHasBody, HOP_BY_HOP };
