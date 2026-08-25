#!/usr/bin/env node
'use strict';

const path = require('path');
const { loadConfig } = require('../src/config');
const { createProxyServer } = require('../src/server');

function printHelp() {
  process.stdout.write(
    [
      'odysseus-proxy — 高可靠流式反向代理 (HTTP + WebSocket)',
      '',
      '用法: odysseus-proxy [--config <文件>]',
      '',
      '选项:',
      '  -c, --config <path>   配置文件路径 (默认: ./proxy.config.json，也可用环境变量 ODYSSEUS_CONFIG)',
      '  -h, --help            显示帮助',
      '',
      '信号:',
      '  SIGTERM / SIGINT / SIGBREAK   优雅停机（停止接收新连接，排空在途请求后退出）',
      '',
    ].join('\n')
  );
}

function parseArgs(argv) {
  const args = {
    config:
      process.env.ODYSSEUS_CONFIG ||
      path.resolve(process.cwd(), 'proxy.config.json'),
  };
  for (let i = 2; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--config' || a === '-c') {
      args.config = argv[i + 1];
      i += 1;
    } else if (a.startsWith('--config=')) {
      args.config = a.slice('--config='.length);
    } else if (a === '--help' || a === '-h') {
      args.help = true;
    } else {
      throw new Error(`未知参数: ${a}`);
    }
  }
  return args;
}

async function main() {
  let args;
  try {
    args = parseArgs(process.argv);
  } catch (e) {
    process.stderr.write(`参数错误: ${e.message}\n`);
    printHelp();
    process.exit(2);
  }

  if (args.help) {
    printHelp();
    process.exit(0);
  }

  let config;
  try {
    config = loadConfig(args.config);
  } catch (e) {
    process.stderr.write(`${e.message}\n`);
    process.exit(1);
  }

  const proxy = createProxyServer(config);

  let shutting = false;
  const onSignal = async (signal) => {
    if (shutting) return;
    shutting = true;
    proxy.logger.warn(`received ${signal}, starting graceful shutdown`);
    try {
      await proxy.shutdown();
      process.exit(0);
    } catch (e) {
      proxy.logger.error('error during shutdown', { error: e.message });
      process.exit(1);
    }
  };
  process.once('SIGTERM', () => onSignal('SIGTERM'));
  process.once('SIGINT', () => onSignal('SIGINT'));
  if (process.platform === 'win32') {
    process.once('SIGBREAK', () => onSignal('SIGBREAK'));
  }

  try {
    await proxy.start();
  } catch (e) {
    proxy.logger.error('failed to start proxy', {
      error: e.message,
      code: e.code,
    });
    process.exit(1);
  }
}

main();
