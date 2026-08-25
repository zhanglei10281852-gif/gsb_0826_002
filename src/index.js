#!/usr/bin/env node
'use strict';

const path = require('path');
const { loadFromFile, ConfigError } = require('./config');
const { ProxyServer } = require('./server');

function parseArgs(argv) {
  const args = { config: null };
  for (let i = 2; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--config' || a === '-c') {
      args.config = argv[++i];
    } else if (a.startsWith('--config=')) {
      args.config = a.slice('--config='.length);
    } else if (a === '--help' || a === '-h') {
      args.help = true;
    }
  }
  return args;
}

function printHelp() {
  process.stdout.write(
    [
      'Reliable Reverse Proxy',
      '',
      'Usage: rrp --config <path-to-config.json>',
      '',
      'Options:',
      '  -c, --config <file>   Path to JSON config (default: ./config.json or $RRP_CONFIG)',
      '  -h, --help            Show this help',
      '',
    ].join('\n')
  );
}

async function main() {
  const args = parseArgs(process.argv);
  if (args.help) {
    printHelp();
    return;
  }

  const configPath =
    args.config || process.env.RRP_CONFIG || path.resolve(process.cwd(), 'config.json');

  let config;
  try {
    config = loadFromFile(configPath);
  } catch (err) {
    if (err instanceof ConfigError) {
      process.stderr.write(`Config error: ${err.message}\n`);
      process.exit(2);
    }
    throw err;
  }

  const server = new ProxyServer(config);
  await server.listen();

  let shuttingDown = false;
  const shutdown = async (signal) => {
    if (shuttingDown) return;
    shuttingDown = true;
    server.logger.info('signal received, shutting down', { signal });
    try {
      await server.close({ timeoutMs: 10000 });
    } finally {
      process.exit(0);
    }
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

if (require.main === module) {
  main().catch((err) => {
    process.stderr.write(`Fatal: ${err && err.stack ? err.stack : err}\n`);
    process.exit(1);
  });
}

module.exports = { main, parseArgs };
