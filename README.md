# Reliable Reverse Proxy (RRP)

A dependency-free, highly reliable **local** reverse proxy for HTTP and
WebSocket. It forwards traffic to different upstreams based on configuration,
streams request/response bodies without buffering, and protects every resolved
upstream target with an independent circuit breaker. Backend only — there is no
UI.

Built entirely on Node.js built-ins (`http`, `https`, `net`, `url`) and tested
with the built-in `node:test` runner. **No external/hosted services are
required** for running or testing.

---

## Highlights (mapping to requirements)

| Requirement | Where |
|---|---|
| Route by host/path **or** resolve target at runtime | [router.js](src/router.js) |
| Streaming request & response bodies (no whole-file buffering) | [proxy.js](src/proxy.js) (`req.pipe`/`res` piping) |
| Correct teardown on cancel / timeout / interrupt / shutdown | [proxy.js](src/proxy.js), [server.js](src/server.js) |
| Per-target circuit breaker, fast-fail + retry hint | [circuit-breaker.js](src/circuit-breaker.js) |
| Single concurrent probe while half-open | [circuit-breaker.js](src/circuit-breaker.js) (`halfOpenMaxProbes`) |
| Target isolation (one target's failure never affects others) | [registry.js](src/registry.js) |
| Retry only safe, not-yet-started, replayable requests | [proxy.js](src/proxy.js) (`canRetry`, `allowRetry`) |
| Bounded reclamation of dynamic target state | [registry.js](src/registry.js) (LRU + TTL GC) |
| Config survives restart | [config.js](src/config.js) (file-driven) |
| Status/observability endpoint | [server.js](src/server.js) (`/status`, `/healthz`) |
| Graceful shutdown with draining | [server.js](src/server.js) (`close()`) |
| Automated tests over real local upstreams | [test/](test) |

---

## Requirements

- Node.js **>= 18** (developed & tested on Node 22).

No `npm install` is needed — there are zero runtime dependencies.

---

## Quick start

```bash
# 1. Copy the example config
cp config.example.json config.json

# 2. Start the proxy
node src/index.js --config config.json
# or
npm start        # reads ./config.json (or $RRP_CONFIG)

# 3. Observe status
curl http://127.0.0.1:8081/status
curl http://127.0.0.1:8081/healthz
```

The proxy listens on `server.host:server.port` (default `127.0.0.1:8080`).
The admin/status API listens separately on `admin.host:admin.port`
(default `127.0.0.1:8081`).

### CLI

```
rrp --config <file>     # or -c <file>
rrp --help              # usage

# Config resolution order:
#   --config <file>  >  $RRP_CONFIG  >  ./config.json
```

Stop with `Ctrl+C` (SIGINT) or `SIGTERM`; the process drains in-flight
exchanges before exiting.

---

## Configuration

Configuration is a single JSON file (see [config.example.json](config.example.json)).
Because the proxy is fully file-driven, **restarting the process re-reads the
same file, so configuration persists across restarts.** Runtime *failure* state
(open breakers) is intentionally not persisted — a fresh process re-probes
upstreams instead of inheriting stale verdicts.

### Top-level sections

```jsonc
{
  "server": { "host": "127.0.0.1", "port": 8080 },   // client-facing listener
  "admin":  { "host": "127.0.0.1", "port": 8081 },   // status/health listener
  "logLevel": "info",                                 // error|warn|info|debug

  "breaker": {
    "failureThreshold": 5,   // consecutive failures before OPEN
    "cooldownMs": 5000,      // OPEN duration before a probe is allowed
    "halfOpenMaxProbes": 1,  // concurrent probes in HALF_OPEN (spec: single)
    "successThreshold": 1    // successes in HALF_OPEN needed to CLOSE
  },

  "registry": {
    "maxTargets": 1000,      // hard cap; LRU eviction beyond this
    "idleTtlMs": 300000,     // evict targets idle longer than this
    "gcIntervalMs": 60000    // background sweep interval
  },

  "retry": {
    "maxRetries": 2,         // extra attempts after the first
    "baseDelayMs": 50,       // exponential backoff base (full jitter)
    "maxDelayMs": 1000,
    "retryableMethods": ["GET", "HEAD", "OPTIONS", "DELETE", "PUT"]
  },

  "proxy": {
    "connectTimeoutMs": 3000,   // WS/TCP connect timeout per attempt
    "upstreamTimeoutMs": 30000  // HTTP idle timeout waiting on upstream
  },

  "routes": [ /* see below */ ]
}
```

Any omitted field falls back to the documented default; only `routes` really
needs to be provided.

### Routes

Each route has an `id`, an optional `match` (host and/or path prefix), and
**either** a static `target` **or** a dynamic `resolve` spec.

Routes are evaluated in order; the first match wins.

**Static target**

```jsonc
{
  "id": "api",
  "match": { "host": "api.localhost", "pathPrefix": "/v1" },
  "target": "http://127.0.0.1:9001"
}
```

- `match.host` supports exact (`api.localhost`) and wildcard (`*.example.com`).
- `match.pathPrefix` matches the path and any deeper sub-path. `/` matches all.
- The client's original path & query are forwarded unchanged; only the origin
  (`scheme://host:port`) of `target` is used.

**Dynamic resolution** (target computed per request):

```jsonc
// From a header value, mapped to a concrete origin:
{
  "id": "tenant",
  "match": { "pathPrefix": "/tenant" },
  "resolve": {
    "kind": "header", "name": "x-tenant",
    "map": { "blue": "http://127.0.0.1:9003", "green": "http://127.0.0.1:9004" }
  }
}

// From a leading path segment, via a template:
{
  "id": "svc",
  "match": { "pathPrefix": "/svc" },
  "resolve": { "kind": "pathSegment", "index": 0, "template": "http://127.0.0.1:{value}" }
}

// From a query parameter:
{
  "id": "go",
  "match": { "pathPrefix": "/go" },
  "resolve": { "kind": "query", "name": "to", "template": "http://127.0.0.1:{value}" }
}
```

`resolve.kind` is one of `header`, `pathSegment`, `query`. The extracted token is
turned into an origin either by a `map` (allow-list) or a `template` (with
`{value}` substituted). If resolution fails, the proxy returns `502` with a
`resolve_failed` body.

---

## Behavior details

### Streaming
Request bodies are piped straight to the upstream and response bodies are piped
straight back. Nothing is buffered to memory or disk, so large uploads and
downloads flow through with constant memory. (Verified by the streaming test,
which asserts chunks arrive spread over time.)

### Retry boundaries (no duplicate side effects)
A request is retried **only** when all of the following hold:
1. the method is in `retry.retryableMethods` (idempotent by config), **and**
2. the request has **no body** (nothing to replay), **and**
3. **no response bytes have been forwarded** to the client yet.

Consequently a `POST` with a body is never retried — its upstream failure status
is forwarded transparently exactly once. This prevents duplicate submissions and
duplicate body sends. When a retryable attempt gets a `5xx`, the failed body is
discarded (not forwarded) so the next attempt can respond cleanly.

### Circuit breaker (per resolved target)
Each concrete resolved origin gets its own breaker with three states:

- **CLOSED** – traffic flows; consecutive failures are counted.
- **OPEN** – after `failureThreshold` consecutive failures, new traffic is
  fast-failed with HTTP `503`, an `error: upstream_unavailable` body, and a
  `Retry-After` header, for `cooldownMs`.
- **HALF_OPEN** – after cooldown, **at most `halfOpenMaxProbes` (default 1)**
  probe request(s) are admitted at a time. A success closes the breaker; a
  failure re-opens it and restarts the cooldown.

Because breakers live per target in the registry, one failing target never
changes another target's availability decision.

### Bounded dynamic state
Dynamic routes can mint unbounded targets over time. The registry caps tracked
targets at `maxTargets` (LRU eviction) and a background sweep evicts targets idle
beyond `idleTtlMs`. Eviction only drops failure metadata; in-flight requests are
never affected and a re-seen target starts fresh in CLOSED.

### Cancellation / timeout / interruption
- **Client cancel**: the upstream request/tunnel is destroyed and resources are
  released; nothing is sent to the gone client.
- **Upstream timeout**: per-attempt timeout yields `504` (or a retry if safe).
- **Connection reset**: both sides are torn down symmetrically.

### Graceful shutdown
On `SIGINT`/`SIGTERM` the server stops accepting new connections, returns `503`
to any new request/upgrade, waits (bounded by a timeout) for in-flight exchanges
to complete, then force-closes anything remaining. `/healthz` reports
`draining` during this window.

---

## Observability

Admin server (default `127.0.0.1:8081`):

- `GET /healthz` → `200 {"status":"ok"}` (or `503 {"status":"draining"}`)
- `GET /status` → JSON snapshot:

```jsonc
{
  "status": "ok",
  "uptimeSec": 42,
  "stats": { "httpRequests": 10, "wsUpgrades": 1, "routed": 9, "unrouted": 1 },
  "inFlight": 0,
  "activeConnections": 1,
  "registry": {
    "size": 2, "maxTargets": 1000, "totalEvicted": 0,
    "targets": [
      {
        "target": "http://127.0.0.1:9001",
        "requestCount": 8, "idleMs": 120,
        "breaker": {
          "state": "closed", "consecutiveFailures": 0, "halfOpenInFlight": 0,
          "retryAfterMs": 0, "totalTrips": 0, "totalSuccesses": 8,
          "totalFailures": 0, "totalRejections": 0
        }
      }
    ]
  },
  "routes": [ { "id": "api", "match": {"host":"api.localhost"}, "type": "static" } ]
}
```

---

## Testing

```bash
npm test
# equivalently:
node --test test/*.test.js
```

The suite starts **real local upstream servers** (plain HTTP, a chunked
streaming server, and a hand-rolled RFC 6455 WebSocket echo server) — no mocks of
the network and no external services. Coverage includes:

- **HTTP forwarding** and **request-body forwarding** (POST echo, integrity).
- **Streaming**: asserts chunks are delivered incrementally, not buffered.
- **WebSocket**: real handshake + bidirectional echo through the proxy.
- **Retry**: bodyless GET recovers past transient upstream 5xx.
- **Retry boundary**: a POST-with-body is hit **exactly once** (no duplicates).
- **Circuit breaker**: trips after threshold, fast-fails with `Retry-After`.
- **Concurrent half-open probing**: only one probe admitted; the other is `503`.
- **Target isolation**: a tripped target doesn't affect a healthy one.
- **Cancellation**: client abort propagates and releases the upstream.
- **Timeout**: slow upstream yields `504` without hanging.
- **State reclamation (GC)**: idle dynamic targets are swept and bounded.
- **Graceful shutdown**: an in-flight request completes while new work is refused.

Plus fast, deterministic unit tests (injected clock) for the breaker state
machine, the LRU+TTL registry, and the router.

---

## Project layout

```
src/
  index.js            CLI entrypoint + signal handling
  server.js           HTTP/WS wiring, admin API, graceful shutdown
  proxy.js            streaming proxy engine, retries, WS tunneling
  circuit-breaker.js  per-target breaker state machine
  registry.js         bounded (LRU + TTL) per-target state store
  router.js           host/path matching + static/dynamic resolution
  config.js           load, validate, default, (file-based) persistence
  logger.js           minimal structured JSON logger
test/
  helpers.js              real local upstream servers + tiny WS/HTTP clients
  integration.test.js     end-to-end scenarios over real upstreams
  circuit-breaker.test.js unit tests (injected clock)
  registry.test.js        unit tests
  router.test.js          unit tests
config.example.json   sample configuration
```

## License

MIT
