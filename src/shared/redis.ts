import { Redis } from 'ioredis';
import { str } from './env.ts';
import { log } from './log.ts';

export function createRedis(opts: { commandTimeout?: number } = {}): Redis {
  const r = new Redis(str('REDIS_URL', 'redis://localhost:6379'), {
    commandTimeout: opts.commandTimeout ?? 500,
    maxRetriesPerRequest: 1,
    enableOfflineQueue: true,
    retryStrategy: (n: number) => Math.min(n * 100, 2000),
  });
  let last = 0;
  r.on('error', (err: Error) => {
    if (Date.now() - last < 5000) return;
    last = Date.now();
    log.warn('redis error', { err, code: 'REDIS_ERROR' });
  });
  return r;
}
