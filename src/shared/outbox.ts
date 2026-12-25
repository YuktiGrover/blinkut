import { randomUUID } from 'node:crypto';
import type { Producer } from 'kafkajs';
import { correlationId, sleep } from './context.ts';
import { relaxedPool, type Db } from './db.ts';
import { SERVICE } from './env.ts';
import { assertEvent, type EventEnvelope, type Topic } from './events.ts';
import { log } from './log.ts';
import { outboxOldest, outboxPending, outboxPublished } from './metrics.ts';

export const OUTBOX_DDL = `
CREATE TABLE IF NOT EXISTS outbox (
  id           bigserial PRIMARY KEY,
  topic        text NOT NULL,
  key          text NOT NULL,
  payload      text NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
  published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS outbox_published ON outbox (published_at) WHERE published_at IS NOT NULL;
`;

export interface NewEvent {
  topic: Topic;
  type: string;
  key: string;
  data: Record<string, unknown>;
  correlationId?: string | null;
}

/** Writes events in the caller's transaction: state and events commit together or not at all. */
export async function enqueue(c: Db, events: NewEvent[]): Promise<void> {
  if (events.length === 0) return;
  const occurred_at = new Date().toISOString();
  const payloads = events.map((e) => {
    const env: EventEnvelope = {
      event_id: randomUUID(),
      type: e.type,
      version: 1,
      occurred_at,
      correlation_id: e.correlationId ?? correlationId() ?? 'none',
      producer: SERVICE,
      key: e.key,
      data: e.data,
    };
    assertEvent(env);
    return JSON.stringify(env);
  });
  // WITH ORDINALITY keeps ids in array order, which is the publish order.
  await c.query(
    `INSERT INTO outbox (topic, key, payload)
     SELECT t, k, p FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS u(t, k, p, n) ORDER BY n`,
    [events.map((e) => e.topic), events.map((e) => e.key), payloads],
  );
}

/**
 * Publishes outbox rows in id order. One relay is active per database (session advisory lock),
 * because two would interleave and break per-key ordering. All its queries use the lock's own
 * connection: lose the session, lose the lock, stop reading.
 *
 * It selects "published_at IS NULL", never "id > last seen": ids are handed out before commit,
 * so a slow transaction can surface a lower id after a higher one has been published.
 * A crash between send and UPDATE republishes, hence at-least-once and idempotent consumers.
 */
export function startRelay(producer: Producer): () => void {
  let running = true;
  void (async () => {
    while (running) {
      let c: Db | undefined;
      try {
        // Relaxed commits: losing a "published" mark in a crash only means publishing that row again.
        c = await relaxedPool.connect();
        const got = await c.query('SELECT pg_try_advisory_lock(777) AS ok');
        if (!got.rows[0].ok) {
          c.release();
          c = undefined;
          await sleep(1000);
          continue;
        }
        log.info('outbox relay is leader');
        let lastStats = 0;
        while (running) {
          const { rows } = await c.query('SELECT id, topic, key, payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 1000');
          if (rows.length) {
            const byTopic = Map.groupBy(rows, (r) => r.topic as string);
            await producer.sendBatch({
              acks: -1,
              topicMessages: [...byTopic].map(([topic, rs]) => ({ topic, messages: rs.map((r) => ({ key: r.key, value: r.payload })) })),
            });
            await c.query('UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])', [rows.map((r) => r.id)]);
            for (const [topic, rs] of byTopic) outboxPublished.inc({ topic }, rs.length);
          }
          if (Date.now() - lastStats > 2000) {
            lastStats = Date.now();
            const s = await c.query('SELECT count(*) AS n, coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 AS age FROM outbox WHERE published_at IS NULL');
            outboxPending.set(s.rows[0].n);
            outboxOldest.set(s.rows[0].age);
            await c.query(`DELETE FROM outbox WHERE id IN (SELECT id FROM outbox WHERE published_at < now() - interval '1 hour' LIMIT 20000)`);
          }
          if (rows.length < 1000) await sleep(rows.length ? 10 : 40);
        }
      } catch (err) {
        log.error('outbox relay failed, retrying', { err, code: 'OUTBOX_RELAY_FAILED' });
        await sleep(1000);
      } finally {
        c?.release(true); // destroy the session so the advisory lock is freed
      }
    }
  })();
  return () => {
    running = false;
  };
}
