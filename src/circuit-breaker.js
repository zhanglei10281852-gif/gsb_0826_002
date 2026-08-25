'use strict';

/**
 * Per-target circuit breaker.
 *
 * States:
 *   CLOSED    - traffic flows; consecutive failures are counted.
 *   OPEN      - fast-fail all traffic until cooldown elapses.
 *   HALF_OPEN - cooldown elapsed; allow up to `halfOpenMaxProbes` concurrent
 *               probe requests. A success (successThreshold reached) closes the
 *               breaker; any failure re-opens it and restarts the cooldown.
 *
 * Each target owns an independent instance so one failing target cannot
 * affect the availability decisions of any other target.
 */

const STATE = Object.freeze({
  CLOSED: 'closed',
  OPEN: 'open',
  HALF_OPEN: 'half_open',
});

class CircuitBreaker {
  constructor(opts = {}, now = Date.now) {
    this.failureThreshold = opts.failureThreshold ?? 5;
    this.cooldownMs = opts.cooldownMs ?? 5000;
    this.halfOpenMaxProbes = opts.halfOpenMaxProbes ?? 1;
    this.successThreshold = opts.successThreshold ?? 1;
    this._now = now;

    this.state = STATE.CLOSED;
    this.consecutiveFailures = 0;
    this.halfOpenSuccesses = 0;
    this.halfOpenInFlight = 0;
    this.openedAt = 0;
    this.nextProbeAt = 0;

    // Observability counters.
    this.totalTrips = 0;
    this.totalSuccesses = 0;
    this.totalFailures = 0;
    this.totalRejections = 0;
  }

  /**
   * Decide whether a request may proceed right now.
   * Returns { allowed: boolean, probe: boolean, reason?, retryAfterMs? }.
   *
   * When allowed & probe is true the caller MUST report the outcome via
   * onSuccess()/onFailure() so the half-open slot is released.
   */
  tryAcquire() {
    const now = this._now();

    if (this.state === STATE.CLOSED) {
      return { allowed: true, probe: false };
    }

    if (this.state === STATE.OPEN) {
      if (now >= this.nextProbeAt) {
        // Transition to half-open and grant the first probe slot.
        this.state = STATE.HALF_OPEN;
        this.halfOpenSuccesses = 0;
        this.halfOpenInFlight = 0;
      } else {
        this.totalRejections += 1;
        return {
          allowed: false,
          probe: false,
          reason: 'circuit_open',
          retryAfterMs: this.nextProbeAt - now,
        };
      }
    }

    // HALF_OPEN: allow only a bounded number of concurrent probes.
    if (this.halfOpenInFlight < this.halfOpenMaxProbes) {
      this.halfOpenInFlight += 1;
      return { allowed: true, probe: true };
    }
    this.totalRejections += 1;
    return {
      allowed: false,
      probe: false,
      reason: 'circuit_half_open_probe_limit',
      retryAfterMs: Math.max(0, this.nextProbeAt - now),
    };
  }

  onSuccess({ probe = false } = {}) {
    this.totalSuccesses += 1;
    if (this.state === STATE.HALF_OPEN) {
      if (probe) this.halfOpenInFlight = Math.max(0, this.halfOpenInFlight - 1);
      this.halfOpenSuccesses += 1;
      if (this.halfOpenSuccesses >= this.successThreshold) {
        this._close();
      }
    } else {
      // Any success in closed state resets the failure streak.
      this.consecutiveFailures = 0;
    }
  }

  onFailure({ probe = false } = {}) {
    this.totalFailures += 1;
    if (this.state === STATE.HALF_OPEN) {
      if (probe) this.halfOpenInFlight = Math.max(0, this.halfOpenInFlight - 1);
      // A failed probe re-opens the breaker and restarts cooldown.
      this._open();
      return;
    }
    if (this.state === STATE.OPEN) {
      // Shouldn't normally happen (fast-fail), but stay open.
      return;
    }
    this.consecutiveFailures += 1;
    if (this.consecutiveFailures >= this.failureThreshold) {
      this._open();
    }
  }

  _open() {
    const now = this._now();
    if (this.state !== STATE.OPEN) this.totalTrips += 1;
    this.state = STATE.OPEN;
    this.openedAt = now;
    this.nextProbeAt = now + this.cooldownMs;
    this.halfOpenSuccesses = 0;
    this.halfOpenInFlight = 0;
  }

  _close() {
    this.state = STATE.CLOSED;
    this.consecutiveFailures = 0;
    this.halfOpenSuccesses = 0;
    this.halfOpenInFlight = 0;
    this.openedAt = 0;
    this.nextProbeAt = 0;
  }

  snapshot() {
    const now = this._now();
    return {
      state: this.state,
      consecutiveFailures: this.consecutiveFailures,
      halfOpenInFlight: this.halfOpenInFlight,
      retryAfterMs:
        this.state === STATE.OPEN ? Math.max(0, this.nextProbeAt - now) : 0,
      totalTrips: this.totalTrips,
      totalSuccesses: this.totalSuccesses,
      totalFailures: this.totalFailures,
      totalRejections: this.totalRejections,
    };
  }
}

module.exports = { CircuitBreaker, STATE };
