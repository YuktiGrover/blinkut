import type { Redis } from 'ioredis';
import { log } from '../shared/log.ts';
import { counter } from '../shared/metrics.ts';

/**
 * One atomic script, one round trip, two decisions:
 *
 * 1. Per-user token bucket (stops bots and retry storms).
 * 2. Virtual waiting room per store and product. Everyone takes a ticket; `served` advances at RATE
 *    per second up to BURST ahead of the last ticket. While demand is below RATE, nobody waits. When a
 *    product goes hot, later tickets wait their turn. The ticket is tied to the user, so a plain
 *    retry after Retry-After keeps their place and hammering does not improve it.
 *
 * Returns {verdict, wait_ms, position}: 0 admitted, 1 user limited, 2 waiting.
 */
export const ADMIT = `
local t = redis.call('TIME') local now = t[1] * 1000 + math.floor(t[2] / 1000)
local ur, ub, rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local b = redis.call('HMGET', KEYS[1], 'n', 't')
local n = math.min(ub, (tonumber(b[1]) or ub) + (now - (tonumber(b[2]) or now)) * ur / 1000)
local ok = n >= 1
if ok then n = n - 1 end
redis.call('HSET', KEYS[1], 'n', tostring(n), 't', now) redis.call('PEXPIRE', KEYS[1], math.ceil(ub / ur * 1000) + 1000)
if not ok then return {1, math.ceil((1 - n) / ur * 1000), 0} end
local s = redis.call('HMGET', KEYS[2], 'seq', 'served', 't')
local seq, served = tonumber(s[1]) or 0, tonumber(s[2]) or burst
served = math.min(seq + burst, served + (now - (tonumber(s[3]) or now)) * rate / 1000)
local mine = tonumber(redis.call('HGET', KEYS[3], ARGV[5]) or '')
if not mine then seq = seq + 1 mine = seq end
redis.call('HSET', KEYS[2], 'seq', seq, 'served', tostring(served), 't', now) redis.call('EXPIRE', KEYS[2], 900)
if mine <= served then redis.call('HDEL', KEYS[3], ARGV[5]) return {0, 0, 0} end
redis.call('HSET', KEYS[3], ARGV[5], mine) redis.call('EXPIRE', KEYS[3], 900)
return {2, math.ceil((mine - served) / rate * 1000), math.ceil(mine - served)}`;

export interface AdmissionConfig {
  userRate: number;
  userBurst: number;
  productRate: number;
  productBurst: number;
}
export type Verdict = { kind: 'admitted' } | { kind: 'user_limited'; waitMs: number } | { kind: 'waiting'; waitMs: number; position: number };

const verdicts = counter('admission_total', 'Reserve admission decisions', ['verdict']);

export class Admission {
  private redis: Redis;
  private cfg: AdmissionConfig;
  private local = { tokens: 0, at: Date.now() };
  constructor(redis: Redis, cfg: AdmissionConfig) {
    this.redis = redis;
    this.cfg = cfg;
    redis.defineCommand('admit', { numberOfKeys: 3, lua: ADMIT });
  }

  private keys(userId: string, product: string): [string, string, string] {
    return [`rl:${userId}`, `wr:{${product}}`, `wr:{${product}}:tickets`];
  }

  async admit(userId: string, product: string): Promise<Verdict> {
    const c = this.cfg;
    let v: Verdict;
    try {
      const [k, wait, pos] = (await (this.redis as any).admit(...this.keys(userId, product), c.userRate, c.userBurst, c.productRate, c.productBurst, userId)) as [number, number, number];
      v = k === 0 ? { kind: 'admitted' } : k === 1 ? { kind: 'user_limited', waitMs: wait } : { kind: 'waiting', waitMs: wait, position: pos };
    } catch (err) {
      // Redis down: fall back to a per-process limit. Failing closed would turn a cache outage into a sales outage.
      log.warn('admission falling back to local limiter', { err, code: 'ADMISSION_DEGRADED' });
      const now = Date.now();
      this.local.tokens = Math.min(c.productRate / 4, this.local.tokens + ((now - this.local.at) * c.productRate) / 4000);
      this.local.at = now;
      v = this.local.tokens >= 1 ? (this.local.tokens--, { kind: 'admitted' }) : { kind: 'user_limited', waitMs: 1000 };
    }
    verdicts.inc({ verdict: v.kind });
    return v;
  }

  /** Read-only view for a "you are number N in line" screen. */
  async position(userId: string, product: string): Promise<{ waiting: boolean; position: number; retry_after_ms: number }> {
    const [, wr, tickets] = this.keys(userId, product);
    const [[mine], [served, t]] = await Promise.all([this.redis.hmget(tickets, userId), this.redis.hmget(wr, 'served', 't')]);
    if (!mine) return { waiting: false, position: 0, retry_after_ms: 0 };
    const now = Number(served) + ((Date.now() - Number(t)) * this.cfg.productRate) / 1000;
    const position = Math.max(0, Math.ceil(Number(mine) - now));
    return { waiting: position > 0, position, retry_after_ms: Math.ceil((position / this.cfg.productRate) * 1000) };
  }
}
