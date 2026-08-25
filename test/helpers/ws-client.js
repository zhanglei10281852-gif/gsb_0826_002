'use strict';

const net = require('net');
const crypto = require('crypto');
const { EventEmitter } = require('events');
const { encodeFrame, createFrameParser } = require('./frames');

function wsConnect({ port, host = '127.0.0.1', path = '/', headersHost = 'localhost' }) {
  return new Promise((resolve, reject) => {
    const sock = net.connect(port, host);
    const ee = new EventEmitter();
    const key = crypto.randomBytes(16).toString('base64');
    let handshook = false;
    let handBuf = Buffer.alloc(0);

    const parser = createFrameParser((frame) => {
      if (frame.opcode === 0x8) {
        ee.emit('close-frame', frame.payload);
        try { sock.end(); } catch { /* noop */ }
        return;
      }
      if (frame.opcode === 0x9) {
        sock.write(encodeFrame(frame.payload, { opcode: 0xa, mask: true }));
        return;
      }
      if (frame.opcode === 0x1 || frame.opcode === 0x0) {
        ee.emit('frame', frame);
        ee.emit('message', frame.payload.toString('utf8'), frame.payload);
      }
    });

    const api = {
      sock,
      send(textOrBuffer) {
        sock.write(encodeFrame(textOrBuffer, { mask: true }));
      },
      close(code = 1000) {
        const payload = Buffer.alloc(2);
        payload.writeUInt16BE(code, 0);
        sock.write(encodeFrame(payload, { opcode: 0x8, mask: true }));
        sock.end();
      },
      on: (ev, cb) => ee.on(ev, cb),
      once: (ev, cb) => ee.once(ev, cb),
    };

    const onData = (chunk) => {
      if (!handshook) {
        handBuf = Buffer.concat([handBuf, chunk]);
        const idx = handBuf.indexOf('\r\n\r\n');
        if (idx === -1) return;
        const head = handBuf.slice(0, idx).toString('latin1');
        const rest = handBuf.slice(idx + 4);
        const m = /^HTTP\/1\.1 (\d{3})[^\r\n]*/.exec(head);
        const status = m ? Number(m[1]) : 0;
        if (status !== 101) {
          sock.removeListener('data', onData);
          sock.destroy();
          reject(
            Object.assign(new Error(`websocket handshake failed: HTTP ${status}`), {
              status,
              headers: head,
            })
          );
          return;
        }
        handshook = true;
        sock.removeListener('data', onData);
        sock.on('data', parser);
        if (rest.length) parser(rest);
        resolve(api);
        ee.emit('open');
        return;
      }
      parser(chunk);
    };

    sock.on('data', onData);
    sock.on('error', (err) => {
      if (!handshook) reject(err);
      else ee.emit('error', err);
    });
    sock.on('close', () => ee.emit('closed'));

    sock.write(
      `GET ${path} HTTP/1.1\r\n` +
        `Host: ${headersHost}\r\n` +
        'Upgrade: websocket\r\n' +
        'Connection: Upgrade\r\n' +
        `Sec-WebSocket-Key: ${key}\r\n` +
        'Sec-WebSocket-Version: 13\r\n' +
        '\r\n'
    );
  });
}

module.exports = { wsConnect };
