import pg from 'pg';
import { int, str } from './env.ts';
import { log } from './log.ts';
import { gauge } from './metrics.ts';

pg.types.setTypeParser(20, Number); // int8: every counter here fits in 2^53

const base: pg.PoolConfig = {
  connectionString: str('DATABASE_URL', 'postgres://blinkut:blinkut@localhost:5432/dev'),
  max: int('DB_POOL', 20),
  connectionTimeoutMillis: 5000,
  idleTimeoutMillis: 30_000,
  statement_timeout: 15_000,
};
export const pool = new pg.Pool(base);

/**
 * Commits here do not wait for the disk (synchronous_commit = off). A crash can lose the last few
 * hundred milliseconds of them, never corrupt anything. Use it only for writes that are safe to
 * lose: a lease that would be taken again, a mark that would be set again, or derived data.
 */
export const relaxedPool = new pg.Pool({ ...base, options: '-c synchronous_commit=off' });
for (const p of [pool, relaxedPool]) p.on('error', (err) => log.warn('idle db connection lost', { err }));

const waiting = gauge('db_pool_waiting', 'Callers queued for a connection');
setInterval(() => waiting.set(pool.waitingCount + relaxedPool.waitingCount), 1000).unref();

export type Db = pg.PoolClient;

export async function tx<T>(fn: (c: Db) => Promise<T>, from: pg.Pool = pool): Promise<T> {
  const c = await from.connect();
  let broken: Error | undefined;
  try {
    await c.query('BEGIN');
    const out = await fn(c);
    await c.query('COMMIT');
    return out;
  } catch (err) {
    await c.query('ROLLBACK').catch((e: Error) => (broken = e));
    throw err;
  } finally {
    c.release(broken);
  }
}

/** Idempotent DDL; the advisory lock stops replicas racing each other at boot. */
export async function migrate(...ddl: string[]): Promise<void> {
  for (let attempt = 1; ; attempt++) {
    try {
      await tx(async (c) => {
        await c.query('SELECT pg_advisory_xact_lock(4242)');
        for (const sql of ddl) await c.query(sql);
      });
      return;
    } catch (err) {
      if (attempt >= 30 || !isTransient(err)) throw err;
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

/** Would the same work succeed later? Decides retry-forever versus dead-letter. */
export function isTransient(err: unknown): boolean {
  const e = err as { code?: string; message?: string; status?: number };
  const code = e?.code ?? '';
  if (/^(08|40|53|57)/.test(code) || code === '55P03') return true;
  if (/^(ECONN|EPIPE|ENOTFOUND|EAI_AGAIN|ETIMEDOUT|EHOST)/.test(code)) return true;
  if (e?.status === 503 || e?.status === 429) return true;
  return /connection terminated|timeout exceeded|timeout expired/i.test(e?.message ?? '');
}
