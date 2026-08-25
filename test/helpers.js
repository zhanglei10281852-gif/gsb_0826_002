'use strict';

const http = require('http');
const net = require('net');
const crypto = require('crypto');

/** Wait for a server to be listening and return its address. */
function listen(server, port = 0, host = '127.0.0.1') {
  return new Promise((resolve) => server.listen(port, host, () => resolve(server.address())));
}

function closeServer(server) {
  return new Promise((resolve) => server.close(() => resolve()));
}

/**
 * A controllable local HTTP upstream.
 * Options:
 *   handler(req,res)  - custom handler; if provided it fully controls responses
 *   failTimes         - respond with 500 for the first N requests
 *   hang              - never respond (simulate timeout)
 */
function makeHttpUpstream(opts = {}) {
  const state = { requests: 0, bodies: [] };
  const server = http.createServer((req, res) => {
    state.requests += 1;
    if (opts.handler) return opts.handler(req, res, state);

    if (opts.hang) {
      // Intentionally never respond.
      return;
    }
    if (opts.failTimes && state.requests <= opts.failTimes) {
      res.writeHead(500);
      res.end('boom');
      return;
    }
    // Echo body for POST/PUT to verify body forwarding.
    if (req.method === 'POST' || req.method === 'PUT') {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const body = Buffer.concat(chunks);
        state.bodies.push(body);
        res.writeHead(200, { 'content-type': 'application/octet-stream' });
        res.end(body);
      });
      return;
    }
    res.writeHead(200, { 'content-type': 'text/plain', 'x-upstream-port': String(server.address().port) });
    res.end('ok:' + state.requests);
  });
  server._state = state;
  return server;
}

/**
 * A streaming upstream that emits `count` chunks of `size` bytes with a delay
 * between them, so tests can assert incremental (non-buffered) delivery.
 */
function makeStreamingUpstream({ chunks = 5, size = 1024, delayMs = 20 } = {}) {
  const server = http.createServer((req, res) => {
    res.writeHead(200, { 'content-type': 'application/octet-stream' });
    let i = 0;
    const tick = () => {
      if (i >= chunks) return res.end();
      res.write(Buffer.alloc(size, i % 256));
      i += 1;
      setTimeout(tick, delayMs);
    };
    tick();
  });
  return server;
}

/**
 * Minimal WebSocket echo upstream implementing just enough of RFC 6455 to
 * complete a handshake and echo text frames. Zero dependencies.
 */
function makeWsEchoUpstream() {
  const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
  const state = { connections: 0 };
  const server = http.createServer();
  server.on('upgrade', (req, socket) => {
    state.connections += 1;
    const key = req.headers['sec-websocket-key'];
    const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
    socket.write(
      'HTTP/1.1 101 Switching Protocols\r\n' +
        'Upgrade: websocket\r\n' +
        'Connection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
    );
    socket.on('data', (buf) => {
      const frame = decodeFrame(buf);
      if (!frame) return;
      if (frame.opcode === 0x8) {
        socket.end(encodeFrame(Buffer.alloc(0), 0x8));
        return;
      }
      // Echo back as a text frame.
      socket.write(encodeFrame(frame.payload, 0x1));
    });
    // Close fully when the peer's FIN arrives so no half-open socket lingers.
    socket.on('end', () => socket.destroy());
    socket.on('error', () => socket.destroy());
  });
  server._state = state;
  return server;
}

function decodeFrame(buf) {
  if (buf.length < 2) return null;
  const opcode = buf[0] & 0x0f;
  const masked = (buf[1] & 0x80) !== 0;
  let len = buf[1] & 0x7f;
  let offset = 2;
  if (len === 126) {
    len = buf.readUInt16BE(2);
    offset = 4;
  } else if (len === 127) {
    len = Number(buf.readBigUInt64BE(2));
    offset = 10;
  }
  let mask;
  if (masked) {
    mask = buf.slice(offset, offset + 4);
    offset += 4;
  }
  const payload = buf.slice(offset, offset + len);
  if (masked) {
    for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
  }
  return { opcode, payload };
}

function encodeFrame(payload, opcode = 0x1) {
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  header[0] = 0x80 | opcode; // FIN + opcode
  return Buffer.concat([header, payload]);
}

/** A tiny WebSocket client (masked frames) for tests. */
function wsConnect({ port, host = '127.0.0.1', path = '/', headers = {} }) {
  const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
  const key = crypto.randomBytes(16).toString('base64');
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, host, () => {
      const lines = [
        `GET ${path} HTTP/1.1`,
        `Host: ${host}:${port}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Key: ${key}`,
        'Sec-WebSocket-Version: 13',
      ];
      for (const [k, v] of Object.entries(headers)) lines.push(`${k}: ${v}`);
      socket.write(lines.join('\r\n') + '\r\n\r\n');
    });

    let handshakeDone = false;
    let buffer = Buffer.alloc(0);
    const pendingReaders = [];

    function dispatchFrames() {
      // Deliver any complete text frames to waiting readers.
      while (pendingReaders.length > 0) {
        const frame = decodeFrame(buffer);
        if (!frame) break;
        // Consume the bytes for this frame from the buffer.
        buffer = Buffer.alloc(0);
        if (frame.opcode === 0x1) {
          const reader = pendingReaders.shift();
          reader(frame.payload.toString());
        } else {
          // Ignore non-text frames for these tests.
          break;
        }
      }
    }

    const api = {
      socket,
      send(text) {
        const payload = Buffer.from(text);
        const mask = crypto.randomBytes(4);
        const masked = Buffer.alloc(payload.length);
        for (let i = 0; i < payload.length; i++) masked[i] = payload[i] ^ mask[i % 4];
        let header;
        const len = payload.length;
        if (len < 126) {
          header = Buffer.alloc(2);
          header[1] = 0x80 | len;
        } else {
          header = Buffer.alloc(4);
          header[1] = 0x80 | 126;
          header.writeUInt16BE(len, 2);
        }
        header[0] = 0x81; // FIN + text
        socket.write(Buffer.concat([header, mask, masked]));
      },
      recv() {
        return new Promise((res) => {
          pendingReaders.push(res);
          dispatchFrames();
        });
      },
      close() {
        socket.destroy();
      },
    };

    socket.on('data', (chunk) => {
      if (!handshakeDone) {
        buffer = Buffer.concat([buffer, chunk]);
        const idx = buffer.indexOf('\r\n\r\n');
        if (idx !== -1) {
          const head = buffer.slice(0, idx).toString();
          if (!/101/.test(head)) {
            reject(new Error('handshake failed: ' + head.split('\r\n')[0]));
            socket.destroy();
            return;
          }
          handshakeDone = true;
          buffer = buffer.slice(idx + 4);
          resolve(api);
          dispatchFrames();
        }
        return;
      }
      buffer = Buffer.concat([buffer, chunk]);
      dispatchFrames();
    });
    socket.on('error', reject);
  });
}

/** Simple HTTP client that returns { status, headers, body }. */
function httpRequest({ port, host = '127.0.0.1', method = 'GET', path = '/', headers = {}, body }) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host, port, method, path, headers }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () =>
        resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) })
      );
    });
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}

module.exports = {
  listen,
  closeServer,
  makeHttpUpstream,
  makeStreamingUpstream,
  makeWsEchoUpstream,
  wsConnect,
  httpRequest,
};
