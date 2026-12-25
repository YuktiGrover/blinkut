import type { Redis } from 'ioredis';
import { sleep } from './context.ts';
import { bool } from './env.ts';
import { AppError } from './errors.ts';

export interface Fault {
  slow_ms?: number;
  error_rate?: number;
}
/** Fault injection shared by all replicas of a service; a no-op unless CHAOS_ENABLED. */
export class Chaos {
  private fault: Fault = {};
  constructor(redis: Redis, target: string) {
    if (!bool('CHAOS_ENABLED')) return;
    setInterval(async () => {
      try {
        this.fault = JSON.parse((await redis.get(`chaos:${target}`)) ?? '{}');
      } catch {
        /* keep the last value */
      }
    }, 500).unref();
  }
  async apply(): Promise<void> {
    if (this.fault.slow_ms) await sleep(this.fault.slow_ms);
    if (this.fault.error_rate && Math.random() < this.fault.error_rate) throw new AppError(500, 'DEPENDENCY_FAILURE', 'backend error');
  }
}
