'use strict';

const http = require('http');

function request(port, opts = {}) {
  return new Promise((resolve, reject) => {
    const body = opts.body;
    const headers = { ...(opts.headers || {}) };
    if (body && headers['content-length'] === undefined && body.length !== undefined) {
      headers['content-length'] = String(body.length);
    }
    const req = http.request(
      {
        host: '127.0.0.1',
        port,
        method: opts.method || (body ? 'POST' : 'GET'),
        path: opts.path || '/',
        headers,
      },
      (res) => {
        const chunks = [];
        let firstByteAt = 0;
        res.on('data', (c) => {
          if (!firstByteAt) firstByteAt = Date.now();
          chunks.push(c);
          if (opts.slowRead) {
            res.pause();
            setTimeout(() => res.resume(), opts.slowRead);
          }
        });
        res.on('end', () =>
          resolve({
            status: res.statusCode,
            headers: res.headers,
            body: Buffer.concat(chunks),
            firstByteAt,
          })
        );
        res.on('error', reject);
        res.on('aborted', () =>
          reject(Object.assign(new Error('response aborted'), { code: 'EABORTED', status: res.statusCode }))
        );
      }
    );
    req.on('error', reject);
    if (typeof opts.bodyStream === 'function') {
      opts.bodyStream(req);
    } else if (body) {
      req.end(body);
    } else {
      req.end();
    }
  });
}

function json(res) {
  return JSON.parse(res.body.toString('utf8'));
}

async function getStatus(proxyPort) {
  const res = await request(proxyPort, { path: '/_proxy/status' });
  return JSON.parse(res.body.toString('utf8'));
}

function expectStatus(reqPromise) {
  return reqPromise.then(
    (res) => {
      const err = new Error(`expected request to fail but got status ${res.status}`);
      throw err;
    },
    (err) => err
  );
}

module.exports = { request, json, getStatus, expectStatus };
