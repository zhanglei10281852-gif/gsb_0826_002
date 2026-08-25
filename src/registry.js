'use strict';

const { CircuitBreaker } = require('./circuit-breaker');

/**
 * Bounded registry of per-target failure state.
 *
 * A "target" is a concrete resolved upstream origin (e.g. http://127.0.0.1:9001).
 * Static routes produce a stable set of targets; dynamic routes can produce an
 * unbounded set over time, so the registry must:
 *   - cap the number of tracked targets (LRU eviction), and
 *   - evict targets that have been idle beyond a TTL.
 *
 * Eviction only discards failure-tracking metadata; it never affects in-flight
 * requests, and a re-seen target simply starts fresh in the CLOSED state.
 */

class TargetRegistry {
  constructor(opts = {}, breakerOpts = {}, now = Date.now) {
    this.maxTargets = opts.maxTargets ?? 1000;
    this.idleTtlMs = opts.idleTtlMs ?? 300000;
    this.gcIntervalMs = opts.gcIntervalMs ?? 60000;
    this._now = now;
    this._breakerOpts = breakerOpts;

    // Map preserves insertion order; we use it as an LRU by re-inserting on touch.
    this._targets = new Map();
    this._gcTimer = null;

    this.totalEvicted = 0;
  }

  _makeEntry(key) {
    return {
      key,
      breaker: new CircuitBreaker(this._breakerOpts, this._now),
      lastUsed: this._now(),
      createdAt: this._now(),
      requestCount: 0,
    };
  }

  /** Get (or create) the state entry for a target, marking it most-recently-used. */
  get(key) {
    let entry = this._targets.get(key);
    if (entry) {
      // Refresh LRU position.
      this._targets.delete(key);
      this._targets.set(key, entry);
    } else {
      entry = this._makeEntry(key);
      this._targets.set(key, entry);
      this._enforceCapacity();
    }
    entry.lastUsed = this._now();
    entry.requestCount += 1;
    return entry;
  }

  has(key) {
    return this._targets.has(key);
  }

  _enforceCapacity() {
    while (this._targets.size > this.maxTargets) {
      // Evict least-recently-used (first inserted / oldest touched).
      const oldestKey = this._targets.keys().next().value;
      this._targets.delete(oldestKey);
      this.totalEvicted += 1;
    }
  }

  /** Remove entries idle beyond TTL. Returns number removed. */
  sweep() {
    const now = this._now();
    let removed = 0;
    for (const [key, entry] of this._targets) {
      if (now - entry.lastUsed >= this.idleTtlMs) {
        this._targets.delete(key);
        removed += 1;
        this.totalEvicted += 1;
      }
    }
    return removed;
  }

  startGc() {
    if (this._gcTimer) return;
    this._gcTimer = setInterval(() => this.sweep(), this.gcIntervalMs);
    if (this._gcTimer.unref) this._gcTimer.unref();
  }

  stopGc() {
    if (this._gcTimer) {
      clearInterval(this._gcTimer);
      this._gcTimer = null;
    }
  }

  size() {
    return this._targets.size;
  }

  snapshot() {
    const targets = [];
    for (const [key, entry] of this._targets) {
      targets.push({
        target: key,
        requestCount: entry.requestCount,
        idleMs: this._now() - entry.lastUsed,
        breaker: entry.breaker.snapshot(),
      });
    }
    return {
      size: this._targets.size,
      maxTargets: this.maxTargets,
      totalEvicted: this.totalEvicted,
      targets,
    };
  }
}

module.exports = { TargetRegistry };
