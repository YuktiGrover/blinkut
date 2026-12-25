import { Chaos } from '../shared/chaos.ts';
import { correlationId, sleep } from '../shared/context.ts';
import { isTransient, migrate, pool } from '../shared/db.ts';
import { bool, int } from '../shared/env.ts';
import { AppError, overloaded } from '../shared/errors.ts';
import { TOPICS } from '../shared/events.ts';
import { createApp, internalUser, onShutdown, start } from '../shared/http.ts';
import { createProducer, ensureTopics, runConsumer } from '../shared/kafka.ts';
import { log } from '../shared/log.ts';
import { counter, gauge, histogram } from '../shared/metrics.ts';
import { OUTBOX_DDL, startRelay } from '../shared/outbox.ts';
import { createRedis } from '../shared/redis.ts';
import { KeyedBatcher, QueueFull } from '../shared/batcher.ts';
import { DDL } from './schema.ts';
import { seed } from './seed.ts';
import { applyBatch, audit, holdBatch, resetStock, stockKey, type HoldOp, type Op, type Reservation, type Result } from './stock.ts';

const RESERVE_TTL = int('RESERVATION_TTL_SECONDS', 120);
const HOLD_TTL = int('HOLD_TTL_SECONDS', 180);

const outcomes = counter('inventory_operations_total', 'Stock operations by result', ['kind', 'outcome']);
const batchSize = histogram('inventory_batch_size', 'Operations per transaction', [], [1, 2, 5, 10, 25, 50, 100, 250, 500]);
const batchTime = histogram('inventory_batch_seconds', 'Transaction time per batch', [], [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 5]);
const depth = gauge('inventory_queue_depth', 'Operations waiting for a batch');

const redis = createRedis();
const chaos = new Chaos(redis, 'inventory');

const batcher = new KeyedBatcher<Op, Result>(
  async (key, ops) => {
    const { store, product } = JSON.parse(key) as { store: string; product: string };
    const t = performance.now();
    await chaos.apply();
    const res = await applyBatch(store, product, ops, RESERVE_TTL);
    batchTime.observe((performance.now() - t) / 1000);
    batchSize.observe(ops.length);
    ops.forEach((o, i) => {
      const r = res[i]!;
      const outcome = r instanceof Error ? ((r as AppError).code ?? 'ERROR') : r.outcome;
      outcomes.inc({ kind: o.kind, outcome });
      // One line per unit that moved, never per refusal: volume is bounded by stock, not by traffic.
      if (!(r instanceof Error) && outcome !== 'noop')
        log.info(`stock ${outcome}`, { reservation_id: r.reservation?.id, order_id: 'orderId' in o ? o.orderId : undefined, correlation_id: o.correlationId ?? r.reservation?.correlation_id });
    });
    return res;
  },
  { maxQueue: int('MAX_QUEUE_PER_PRODUCT', 4000) },
);
setInterval(() => depth.set(batcher.depth), 1000).unref();

async function submit(store: string, product: string, op: Op): Promise<Result> {
  try {
    return await batcher.submit(JSON.stringify({ store, product }), op, op.kind !== 'reserve');
  } catch (err) {
    if (err instanceof QueueFull) throw overloaded('OVERLOADED', 'too many people want this product right now');
    throw err;
  }
}

await migrate(DDL, OUTBOX_DDL);
if (bool('SEED', true)) await seed();
await ensureTopics();
const producer = await createProducer();
const stopRelay = startRelay(producer);

const app = createApp({ ready: () => pool.query('SELECT 1') });
const id = { type: 'string', minLength: 1, maxLength: 100 } as const;

app.post<{ Body: { store_id: string; product_id: string; qty: number; fallback?: 'nearest' } }>(
  '/internal/reserve',
  {
    schema: {
      body: {
        type: 'object',
        required: ['store_id', 'product_id', 'qty'],
        properties: { store_id: id, product_id: id, qty: { type: 'integer', minimum: 1, maximum: 100 }, fallback: { enum: ['nearest'] } },
      },
    },
  },
  async (req, reply) => {
    const { store_id, product_id, qty, fallback } = req.body;
    const idem = req.headers['idempotency-key'];
    const op: Op = { kind: 'reserve', userId: internalUser(req), qty, idemKey: typeof idem === 'string' ? idem.slice(0, 200) : undefined, anyStore: fallback === 'nearest', correlationId: correlationId() };
    const respond = (r: Result) => {
      const v = r.reservation!;
      return reply.code(201).send({
        reservation_id: v.id, store_id: v.store_id, product_id: v.product_id, qty: v.qty, status: v.status,
        expires_at: v.expires_at, ...(v.store_id !== store_id && { requested_store_id: store_id, fulfilled_by: 'nearest_store' }),
      });
    };
    try {
      return respond(await submit(store_id, product_id, op));
    } catch (err) {
      if (!(err instanceof AppError && err.code === 'SOLD_OUT') || fallback !== 'nearest') throw err;
      // Bonus: try the closest stores that show stock. Each attempt goes through the same locked path.
      const { rows } = await pool.query(
        `SELECT s.store_id FROM stock s JOIN stores t USING (store_id), (SELECT lat, lng FROM stores WHERE store_id = $1) o
         WHERE s.product_id = $2 AND s.available >= $3 AND s.store_id <> $1
         ORDER BY (t.lat - o.lat) ^ 2 + ((t.lng - o.lng) * cos(radians(o.lat))) ^ 2 LIMIT 3`,
        [store_id, product_id, qty],
      );
      for (const r of rows) {
        try {
          return respond(await submit(r.store_id, product_id, op));
        } catch (e) {
          if (!(e instanceof AppError && e.code === 'SOLD_OUT')) throw e;
        }
      }
      throw err;
    }
  },
);

const holds = new KeyedBatcher<HoldOp, Reservation>((_key, ops) => holdBatch(ops, HOLD_TTL), { maxBatch: 200 });
app.post<{ Params: { id: string } }>('/internal/reservations/:id/hold', { schema: { params: { type: 'object', properties: { id: { type: 'string', format: 'uuid' } } } } }, async (req) => {
  await chaos.apply();
  try {
    return await holds.submit('hold', { id: req.params.id.toLowerCase(), userId: internalUser(req) });
  } catch (err) {
    if (err instanceof QueueFull) throw overloaded('OVERLOADED', 'too many checkouts right now');
    throw err;
  }
});

app.delete<{ Params: { id: string } }>('/internal/reservations/:id', { schema: { params: { type: 'object', properties: { id: { type: 'string', format: 'uuid' } } } } }, async (req) => {
  const r = (await pool.query('SELECT store_id, product_id, status FROM reservations WHERE id = $1 AND user_id = $2', [req.params.id, internalUser(req)])).rows[0];
  if (!r) throw new AppError(404, 'RESERVATION_NOT_FOUND', 'no such reservation');
  // A HELD reservation belongs to an order; only the saga may release it.
  if (r.status === 'HELD') throw new AppError(409, 'RESERVATION_IN_CHECKOUT', 'payment is in progress for this reservation');
  const res = await submit(r.store_id, r.product_id, { kind: 'release', reservationId: req.params.id, reason: 'user_cancelled', correlationId: correlationId() });
  return { reservation_id: req.params.id, status: res.reservation?.status };
});

app.post<{ Body: { store_id: string; product_id: string; stock: number } }>('/internal/setup', async (req) => {
  const { store_id, product_id, stock } = req.body;
  await resetStock(store_id, product_id, stock);
  return { ok: true };
});

app.get<{ Querystring: { store_id: string; product_id: string } }>('/internal/audit', async (req) => audit(pool, req.query.store_id, req.query.product_id));

/** Whole-database check: any row where counters and ledger disagree is a bug. */
app.get('/internal/audit/all', async () => {
  const { rows } = await pool.query(
    `SELECT count(*)::int AS products, coalesce(sum(s.total), 0)::int AS total, coalesce(sum(s.sold), 0)::int AS sold,
       coalesce(sum(s.reserved), 0)::int AS reserved, coalesce(sum(s.available), 0)::int AS available,
       coalesce(sum(greatest(0, coalesce(l.sold, 0) + coalesce(l.reserved, 0) - s.total)), 0)::int AS oversold,
       count(*) FILTER (WHERE s.sold <> coalesce(l.sold, 0) OR s.reserved <> coalesce(l.reserved, 0))::int AS inconsistent
     FROM stock s LEFT JOIN (
       SELECT store_id, product_id, epoch, sum(qty) FILTER (WHERE status = 'CONFIRMED') AS sold,
         sum(qty) FILTER (WHERE status IN ('ACTIVE','HELD')) AS reserved
       FROM reservations GROUP BY 1, 2, 3) l USING (store_id, product_id, epoch)`,
  );
  return rows[0];
});

/** Saga commands. Batching by reservation means one transaction per product, not per order. */
await runConsumer({
  groupId: 'inventory-settlement',
  topics: [TOPICS.orders],
  producer,
  handle: async (events) => {
    const results = await Promise.allSettled(
      events
        .filter((e) => e.type === 'OrderPaid' || e.type === 'OrderCancelled')
        .map((e) =>
          submit(e.data.store_id, e.data.product_id, {
            kind: e.type === 'OrderPaid' ? 'confirm' : 'release',
            reservationId: e.data.reservation_id,
            orderId: e.data.order_id,
            reason: e.data.reason ?? 'order_cancelled',
            correlationId: e.correlation_id,
          }),
        ),
    );
    const failed = results.flatMap((r) => (r.status === 'rejected' ? [r.reason as unknown] : []));
    // Prefer reporting a transient failure so the batch is retried, not dead-lettered.
    if (failed.length) throw failed.find(isTransient) ?? failed[0];
  },
});

/** TTL sweeper. Safe on every replica: the row lock and state check make a double expiry a no-op. */
let sweeping = true;
void (async () => {
  while (sweeping) {
    try {
      const { rows } = await pool.query(`SELECT id, store_id, product_id FROM reservations WHERE status IN ('ACTIVE','HELD') AND expires_at <= now() ORDER BY expires_at LIMIT 2000`);
      await Promise.all(rows.map((r) => submit(r.store_id, r.product_id, { kind: 'expire', reservationId: r.id, reason: 'ttl' })));
      if (rows.length < 2000) await sleep(500);
    } catch (err) {
      log.error('expiry sweep failed', { err, code: 'SWEEP_FAILED' });
      await sleep(1000);
    }
  }
})();

onShutdown(async () => {
  sweeping = false;
  stopRelay();
  await sleep(200);
  await producer.disconnect();
});
await start(app);
