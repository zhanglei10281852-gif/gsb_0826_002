'use strict';

/**
 * Minimal structured JSON logger. Zero dependencies.
 * Levels: error(0) < warn(1) < info(2) < debug(3)
 */

const LEVELS = { error: 0, warn: 1, info: 2, debug: 3 };

class Logger {
  constructor(level = 'info', stream = process.stdout) {
    this.level = LEVELS[level] === undefined ? LEVELS.info : LEVELS[level];
    this.stream = stream;
  }

  _log(levelName, msg, fields) {
    if (LEVELS[levelName] > this.level) return;
    const record = {
      ts: new Date().toISOString(),
      level: levelName,
      msg,
      ...(fields || {}),
    };
    try {
      this.stream.write(JSON.stringify(record) + '\n');
    } catch {
      // Never let logging crash the proxy.
    }
  }

  error(msg, fields) { this._log('error', msg, fields); }
  warn(msg, fields) { this._log('warn', msg, fields); }
  info(msg, fields) { this._log('info', msg, fields); }
  debug(msg, fields) { this._log('debug', msg, fields); }

  child(baseFields) {
    const parent = this;
    return {
      error: (m, f) => parent.error(m, { ...baseFields, ...f }),
      warn: (m, f) => parent.warn(m, { ...baseFields, ...f }),
      info: (m, f) => parent.info(m, { ...baseFields, ...f }),
      debug: (m, f) => parent.debug(m, { ...baseFields, ...f }),
    };
  }
}

module.exports = { Logger, LEVELS };
