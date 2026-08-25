'use strict';

const LEVELS = { error: 0, warn: 1, info: 2, debug: 3 };

function safeMeta(meta) {
  if (!meta) return '';
  try {
    return JSON.stringify(meta);
  } catch {
    return '[unserializable]';
  }
}

function createLogger(level = 'info') {
  const threshold = Object.prototype.hasOwnProperty.call(LEVELS, level)
    ? LEVELS[level]
    : LEVELS.info;

  function log(lvl, msg, meta) {
    if (LEVELS[lvl] > threshold) return;
    const ts = new Date().toISOString();
    const line = `${ts} [${lvl}] ${msg}${meta ? ' ' + safeMeta(meta) : ''}`;
    if (lvl === 'error') {
      process.stderr.write(line + '\n');
    } else {
      process.stdout.write(line + '\n');
    }
  }

  return {
    level,
    error: (msg, meta) => log('error', msg, meta),
    warn: (msg, meta) => log('warn', msg, meta),
    info: (msg, meta) => log('info', msg, meta),
    debug: (msg, meta) => log('debug', msg, meta),
    child(context) {
      const prefix = context ? `[${context}] ` : '';
      return {
        error: (msg, meta) => log('error', prefix + msg, meta),
        warn: (msg, meta) => log('warn', prefix + msg, meta),
        info: (msg, meta) => log('info', prefix + msg, meta),
        debug: (msg, meta) => log('debug', prefix + msg, meta),
      };
    },
  };
}

module.exports = { createLogger };
