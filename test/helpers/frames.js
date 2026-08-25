'use strict';

const crypto = require('crypto');

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function encodeFrame(data, { opcode = 0x1, mask = false } = {}) {
  const payload = Buffer.isBuffer(data) ? data : Buffer.from(String(data), 'utf8');
  const len = payload.length;
  const maskBit = mask ? 0x80 : 0x00;

  let header;
  if (len < 126) {
    header = Buffer.from([0x80 | opcode, maskBit | len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = maskBit | 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = maskBit | 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }

  if (mask) {
    const key = crypto.randomBytes(4);
    const masked = Buffer.from(payload);
    for (let i = 0; i < masked.length; i += 1) {
      masked[i] ^= key[i % 4];
    }
    return Buffer.concat([header, key, masked]);
  }
  return Buffer.concat([header, payload]);
}

function createFrameParser(onFrame) {
  let buffer = Buffer.alloc(0);
  return function parse(chunk) {
    buffer = buffer.length === 0 ? chunk : Buffer.concat([buffer, chunk]);
    let offset = 0;
    for (;;) {
      if (buffer.length - offset < 2) break;
      const b0 = buffer[offset];
      const b1 = buffer[offset + 1];
      const opcode = b0 & 0x0f;
      const masked = !!(b1 & 0x80);
      let len = b1 & 0x7f;
      let headerLen = 2;
      if (len === 126) {
        if (buffer.length - offset < 4) break;
        len = buffer.readUInt16BE(offset + 2);
        headerLen = 4;
      } else if (len === 127) {
        if (buffer.length - offset < 10) break;
        len = Number(buffer.readBigUInt64BE(offset + 2));
        headerLen = 10;
      }
      let maskKey = null;
      if (masked) {
        if (buffer.length - offset < headerLen + 4) break;
        maskKey = buffer.slice(offset + headerLen, offset + headerLen + 4);
        headerLen += 4;
      }
      if (buffer.length - offset < headerLen + len) break;
      let payload = buffer.slice(offset + headerLen, offset + headerLen + len);
      if (masked) {
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i += 1) {
          payload[i] ^= maskKey[i % 4];
        }
      }
      onFrame({ opcode, payload });
      offset += headerLen + len;
    }
    buffer = buffer.slice(offset);
  };
}

module.exports = { encodeFrame, createFrameParser, WS_GUID };
