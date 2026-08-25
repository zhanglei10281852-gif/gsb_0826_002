'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { Router } = require('../src/router');

function mk(routes) {
  return new Router(routes, { debug() {}, info() {}, warn() {}, error() {} });
}

test('matches by host and path prefix', () => {
  const r = mk([
    { id: 'a', match: { host: 'api.localhost', pathPrefix: '/v1' }, target: 'http://127.0.0.1:9001' },
    { id: 'b', match: { pathPrefix: '/' }, target: 'http://127.0.0.1:9002' },
  ]);
  assert.strictEqual(r.match('api.localhost', '/v1/users').id, 'a');
  assert.strictEqual(r.match('api.localhost:8080', '/v1').id, 'a');
  assert.strictEqual(r.match('other.localhost', '/v1/users').id, 'b');
});

test('wildcard host match', () => {
  const r = mk([{ id: 'w', match: { host: '*.example.com' }, target: 'http://127.0.0.1:9001' }]);
  assert.ok(r.match('a.example.com', '/'));
  assert.strictEqual(r.match('example.com', '/'), null);
});

test('static target resolves directly', () => {
  const r = mk([{ id: 's', match: { pathPrefix: '/' }, target: 'http://127.0.0.1:9001/base' }]);
  const route = r.match('h', '/x');
  const out = r.resolve(route, { headers: {}, pathname: '/x', search: '' });
  assert.strictEqual(out.targetUrl, 'http://127.0.0.1:9001');
});

test('dynamic resolve via header map', () => {
  const r = mk([
    {
      id: 'd',
      match: { pathPrefix: '/t' },
      resolve: { kind: 'header', name: 'x-tenant', map: { blue: 'http://127.0.0.1:9003' } },
    },
  ]);
  const route = r.match('h', '/t/a');
  const ok = r.resolve(route, { headers: { 'x-tenant': 'blue' }, pathname: '/t/a', search: '' });
  assert.strictEqual(ok.targetUrl, 'http://127.0.0.1:9003');
  const bad = r.resolve(route, { headers: { 'x-tenant': 'red' }, pathname: '/t/a', search: '' });
  assert.ok(bad.error);
  const missing = r.resolve(route, { headers: {}, pathname: '/t/a', search: '' });
  assert.ok(missing.error);
});

test('dynamic resolve via path segment template', () => {
  const r = mk([
    {
      id: 'p',
      match: { pathPrefix: '/svc' },
      resolve: { kind: 'pathSegment', index: 0, template: 'http://127.0.0.1:{value}' },
    },
  ]);
  const route = r.match('h', '/svc/9100/thing');
  const out = r.resolve(route, { headers: {}, pathname: '/svc/9100/thing', search: '' });
  assert.strictEqual(out.targetUrl, 'http://127.0.0.1:9100');
});

test('dynamic resolve via query param', () => {
  const r = mk([
    {
      id: 'q',
      match: { pathPrefix: '/go' },
      resolve: { kind: 'query', name: 'to', template: 'http://127.0.0.1:{value}' },
    },
  ]);
  const route = r.match('h', '/go');
  const out = r.resolve(route, { headers: {}, pathname: '/go', search: '?to=9200' });
  assert.strictEqual(out.targetUrl, 'http://127.0.0.1:9200');
});
