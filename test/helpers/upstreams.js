'use strict';

const http = require('http');
const crypto = require('crypto');
const { encodeFrame, createFrameParser, WS_GUID } = require('./frames');

function listen(server) {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      resolve(server.address().port);
    });
  });
}

function hashBody(payload) {
  return crypto.createHash('sha256').update(payload).digest('hex');
}

// A real local HTTP upstream whose behaviour can be switched at runtime.
async function createHttpUpstream() {
  let mode = 'echo';
  let counter = 0;
  const hits = [];
  const held = [];
  const uploads = [];
  const sockets = new Set();

  const server = http.createServer((req, res) => {
    const n = ++counter;
    hits.push({
      n,
      method: req.method,
      url: req.url,
      host: req.headers.host,
      xff: req.headers['x-forwarded-for'],
      at: Date.now(),
    });

    if (mode === 'reset-pre-headers') {
      req.socket.destroy();
      return;
    }

    if (mode === 'flaky-reset-once') {
      if (n === 1) {
        req.socket.destroy();
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, n, method: req.method, url: req.url }));
      return;
    }

    if (mode === 'flaky-upload') {
      if (n === 1) {
        req.socket.destroy();
        return;
      }
      mode = 'upload-hash';
      // fall through to upload handling below
    }

    if (mode === 'hold') {
      held.push({ req, res, n });
      return;
    }

    if (mode === 'echo') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          ok: true,
          n,
          method: req.method,
          url: req.url,
          host: req.headers.host,
          xff: req.headers['x-forwarded-for'],
        })
      );
      return;
    }

    if (mode === 'status-500') {
      res.writeHead(500, { 'content-type': 'text/plain' });
      res.end('internal error');
      return;
    }

    if (mode === 'big-download') {
      const total = 8 * 1024 * 1024;
      res.writeHead(200, {
        'content-type': 'application/octet-stream',
        'content-length': String(total),
      });
      let sent = 0;
      const loop = () => {
        while (sent < total) {
          const part = Buffer.alloc(Math.min(64 * 1024, total - sent), 0x61);
          sent += part.length;
          if (sent === total) {
            res.end(part);
            return;
          }
          if (!res.write(part)) {
            res.once('drain', loop);
            return;
          }
        }
      };
      loop();
      return;
    }

    if (mode === 'slow-ticks') {
      res.writeHead(200, { 'content-type': 'text/plain' });
      res.write('start\n');
      let ticks = 0;
      const timer = setInterval(() => {
        ticks += 1;
        res.write(`tick ${ticks}\n`);
        if (ticks >= 10) {
          clearInterval(timer);
          res.end('end\n');
        }
      }, 60);
      res.on('close', () => clearInterval(timer));
      return;
    }

    if (mode === 'reset-mid-body') {
      res.writeHead(200, { 'content-type': 'application/octet-stream' });
      res.write(Buffer.alloc(4096, 0x62));
      setTimeout(() => req.socket.destroy(), 30);
      return;
    }

    if (mode === 'upload-hash') {
      const hash = crypto.createHash('sha256');
      let size = 0;
      req.on('data', (c) => {
        hash.update(c);
        size += c.length;
      });
      req.on('end', () => {
        const digest = hash.digest('hex');
        uploads.push({ size, digest });
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true, size, sha256: digest, n }));
      });
      req.on('error', () => { /* torn down by proxy/client */ });
      return;
    }

    res.writeHead(404, { 'content-type': 'text/plain' });
    res.end('unknown upstream mode');
  });

  server.on('connection', (sock) => {
    sockets.add(sock);
    sock.on('close', () => sockets.delete(sock));
  });

  const port = await listen(server);

  return {
    port,
    server,
    hits,
    uploads,
    held,
    get count() {
      return counter;
    },
    setMode(m) {
      mode = m;
    },
    releaseHeld(status = 200) {
      const pending = held.splice(0);
      for (const h of pending) {
        if (!h.res.destroyed) {
          h.res.writeHead(status, { 'content-type': 'application/json' });
          h.res.end(JSON.stringify({ ok: true, n: h.n }));
        }
      }
    },
    destroyAllSockets() {
      for (const s of sockets) s.destroy();
    },
    close() {
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

// A real local WebSocket upstream (minimal RFC 6455 server, no deps).
async function createWsUpstream({ rejectStatus = 0 } = {}) {
  const conns = [];
  const server = http.createServer((req, res) => {
    res.writeHead(426, { 'content-type': 'text/plain' });
    res.end('upgrade required');
  });

  server.on('upgrade', (req, socket, head) => {
    if (rejectStatus) {
      socket.write(
        `HTTP/1.1 ${rejectStatus} ${rejectStatus === 403 ? 'Forbidden' : 'Error'}\r\n` +
          'Content-Length: 0\r\n' +
          'Connection: close\r\n' +
          '\r\n'
      );
      socket.end();
      return;
    }
    const key = req.headers['sec-websocket-key'];
    const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
        'Upgrade: websocket\r\n' +
        'Connection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${accept}\r\n` +
        '\r\n'
    );
    const conn = { socket, messages: [], closed: false, openedAt: Date.now() };
    conns.push(conn);
    const parser = createFrameParser(({ opcode, payload }) => {
      if (opcode === 0x8) {
        conn.closed = true;
        socket.write(encodeFrame(payload, { opcode: 0x8, mask: false }));
        socket.end();
      } else if (opcode === 0x9) {
        socket.write(encodeFrame(payload, { opcode: 0xa, mask: false }));
      } else if (opcode === 0x1) {
        conn.messages.push(payload.toString('utf8'));
        socket.write(encodeFrame(payload, { opcode: 0x1, mask: false }));
      }
    });
    socket.on('data', parser);
    if (head && head.length) parser(head);
    socket.on('end', () => socket.destroy());
    socket.on('close', () => {
      conn.closed = true;
    });
    socket.on('error', () => {
      conn.closed = true;
    });
  });

  const port = await listen(server);

  return {
    port,
    server,
    conns,
    get openCount() {
      return conns.filter((c) => !c.closed).length;
    },
    close() {
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

module.exports = { createHttpUpstream, createWsUpstream, hashBody, listen };
