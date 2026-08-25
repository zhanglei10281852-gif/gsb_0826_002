'use strict';

const STATE_CLOSED = 'closed';
const STATE_OPEN = 'open';
const STATE_HALF_OPEN = 'half-open';

class CircuitBreaker {
  constructor(key, opts) {
    this.key = key;
    this.threshold = opts.failureThreshold;
    this.cooldownMs = opts.openCooldownMs;

    this.state = STATE_CLOSED;
    this.consecutiveFailures = 0;
    this.cooldownUntil = 0;

    this.inFlight = 0;
    this.probeInFlight = false;

    const now = Date.now();
    this.createdAt = now;
    this.lastUsedAt = now;
    this.lastStateChangeAt = now;

    this.totals = {
      requests: 0,
      successes: 0,
      failures: 0,
      rejected: 0,
      probes: 0,
    };
  }

  begin(now = Date.now()) {
    this.lastUsedAt = now;
    this.totals.requests += 1;

    if (this.state === STATE_CLOSED) {
      this.inFlight += 1;
      return { allowed: true, probe: false, state: this.state };
    }

    if (this.state === STATE_OPEN) {
      const remaining = this.cooldownUntil - now;
      if (remaining > 0) {
        this.totals.rejected += 1;
        return { allowed: false, retryAfterMs: remaining, state: this.state };
      }
      this.state = STATE_HALF_OPEN;
      this.lastStateChangeAt = now;
      this.probeInFlight = true;
      this.inFlight += 1;
      this.totals.probes += 1;
      return { allowed: true, probe: true, state: this.state };
    }

    // half-open: a probe is already in flight, every other request is fast-failed
    this.totals.rejected += 1;
    return { allowed: false, retryAfterMs: 1000, state: this.state, probeInFlight: true };
  }

  end(success, now = Date.now()) {
    if (this.inFlight > 0) this.inFlight -= 1;
    this.lastUsedAt = now;

    if (success) {
      this.totals.successes += 1;
      this.consecutiveFailures = 0;
      if (this.state === STATE_HALF_OPEN || this.state === STATE_OPEN) {
        this.state = STATE_CLOSED;
        this.lastStateChangeAt = now;
        this.cooldownUntil = 0;
      }
      this.probeInFlight = false;
      return;
    }

    this.recordFailure(now);
    this.probeInFlight = false;
  }

  noteFailure(now = Date.now()) {
    // Used for failures discovered after the request was already settled
    // (e.g. upstream connection reset in the middle of a streamed response).
    this.recordFailure(now);
  }

  recordFailure(now = Date.now()) {
    this.totals.failures += 1;
    this.consecutiveFailures += 1;
    this.lastUsedAt = now;

    if (this.state === STATE_HALF_OPEN) {
      // Probe failed: go straight back to isolation and restart the cooldown.
      this.state = STATE_OPEN;
      this.lastStateChangeAt = now;
      this.cooldownUntil = now + this.cooldownMs;
      return;
    }
    if (this.state === STATE_CLOSED && this.consecutiveFailures >= this.threshold) {
      this.state = STATE_OPEN;
      this.lastStateChangeAt = now;
      this.cooldownUntil = now + this.cooldownMs;
    }
  }

  snapshot(now = Date.now()) {
    const retryAfterMs =
      this.state === STATE_CLOSED ? 0 : Math.max(0, this.cooldownUntil - now);
    return {
      key: this.key,
      state: this.state,
      consecutiveFailures: this.consecutiveFailures,
      failureThreshold: this.threshold,
      inFlight: this.inFlight,
      probeInFlight: this.probeInFlight,
      retryAfterMs,
      retryAfterSec: Math.ceil(retryAfterMs / 1000),
      openCooldownMs: this.cooldownMs,
      createdAt: this.createdAt,
      lastUsedAt: this.lastUsedAt,
      lastStateChangeAt: this.lastStateChangeAt,
      totals: { ...this.totals },
    };
  }
}

class BreakerRegistry {
  constructor(opts, logger) {
    this.opts = opts;
    this.logger = logger;
    this.targets = new Map();
    this._sweepTimer = null;
    if (opts.sweepIntervalMs > 0) {
      this._sweepTimer = setInterval(() => this.sweep(), opts.sweepIntervalMs);
      if (this._sweepTimer.unref) this._sweepTimer.unref();
    }
  }

  get(key) {
    let breaker = this.targets.get(key);
    if (!breaker) {
      breaker = new CircuitBreaker(key, this.opts);
      this.targets.set(key, breaker);
      this.logger && this.logger.debug('circuit breaker created', { target: key });
    }
    return breaker;
  }

  size() {
    return this.targets.size;
  }

  sweep(now = Date.now()) {
    let reclaimed = 0;
    for (const [key, breaker] of this.targets) {
      if (breaker.inFlight > 0) continue;
      const idleFor = now - breaker.lastUsedAt;
      if (idleFor < this.opts.idleTtlMs) continue;
      // Never reclaim while a probe might still be decided, or while an
      // open cooldown has not elapsed (that would silently drop isolation).
      if (breaker.state === STATE_HALF_OPEN) continue;
      if (breaker.state === STATE_OPEN && breaker.cooldownUntil > now) continue;
      this.targets.delete(key);
      reclaimed += 1;
      this.logger && this.logger.debug('circuit breaker reclaimed', {
        target: key,
        idleForMs: idleFor,
      });
    }
    return reclaimed;
  }

  snapshot(now = Date.now()) {
    const out = {};
    for (const [key, breaker] of this.targets) {
      out[key] = breaker.snapshot(now);
    }
    return out;
  }

  close() {
    if (this._sweepTimer) {
      clearInterval(this._sweepTimer);
      this._sweepTimer = null;
    }
  }
}

module.exports = {
  CircuitBreaker,
  BreakerRegistry,
  STATE_CLOSED,
  STATE_OPEN,
  STATE_HALF_OPEN,
};
