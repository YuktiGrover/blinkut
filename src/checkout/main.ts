import { createHash } from 'node:crypto';
import { correlationId, sleep } from '../shared/context.ts';
import { migrate, pool } from '../shared/db.ts';
import { str } from '../shared/env.ts';
import { AppError } from '../shared/errors.ts';
import { TOPICS } from '../shared/events.ts';
import { createApp, internalUser, onShutdown, start } from '../shared/http.ts';
import { createProducer, ensureTopics, runConsumer } from '../shared/kafka.ts';
import { log } from '../shared/log.ts';
import { counter } from '../shared/metrics.ts';
import { OUTBOX_DDL, startRelay } from '../shared/outbox.ts';
import { verifyWebhook } from '../shared/signature.ts';
import { Upstream } from '../shared/upstream.ts';
import { applyPayment, checkout, onInventoryEvents, startSagaWorker, view } from './saga.ts';
import { DDL } from './schema.ts';
import { parsePaymentEvent } from './webhook.ts';

const SECRET = str('WEBHOOK_SECRET', 'whsec_aiopen_r2_test');
const webhooks = counter('webhooks_total', 'Payment webhooks by result', ['result']);

const inventory = new Upstream('inventory', str('INVENTORY_URL', 'http://localhost:8082'), { timeoutMs: 3000, maxInflight: 500 });
const provider = new Upstream('payment-provider', str('PROVIDER_URL', 'http://localhost:8084'), { timeoutMs: 3000, maxInflight: 1000 });

await migrate(DDL, OUTBOX_DDL);
await ensureTopics();
const producer = await createProducer();
const stopRelay = startRelay(producer);

const app = createApp({ ready: () => pool.query('SELECT 1') });
const uuid = { type: 'string', format: 'uuid' } as const;

app.post<{ Body: { reservation_id: string; payment_method?: string } }>(
  '/internal/checkout',
  { schema: { body: { type: 'object', required: ['reservation_id'], properties: { reservation_id: uuid, payment_method: { type: 'string', pattern: '^[A-Za-z0-9_-]{1,64}$' } } } } },
  async (req, reply) => {
    const key = req.headers['idempotency-key'];
    if (typeof key !== 'string' || !key || key.length > 200) throw new AppError(400, 'IDEMPOTENCY_KEY_REQUIRED', 'send an Idempotency-Key header (1 to 200 characters)');
    const { order, replayed } = await checkout(inventory, internalUser(req), key, req.body, correlationId()!);
    if (replayed) reply.header('idempotency-replayed', 'true');
    return reply.code(201).send(view(order));
  },
);

app.get<{ Params: { id: string } }>('/internal/orders/:id', { schema: { params: { type: 'object', properties: { id: uuid } } } }, async (req) => {
  const o = (await pool.query('SELECT * FROM orders WHERE id = $1 AND user_id = $2', [req.params.id, internalUser(req)])).rows[0];
  if (!o) throw new AppError(404, 'ORDER_NOT_FOUND', 'no such order');
  return view(o);
});

app.post('/internal/payments/webhook', async (req) => {
  const raw = req.rawBody ?? Buffer.alloc(0);
  const sig = req.headers['x-signature'];
  const verdict = verifyWebhook(SECRET, typeof sig === 'string' ? sig : undefined, raw);
  if (verdict !== 'ok') {
    webhooks.inc({ result: `signature_${verdict}` });
    log.warn('webhook rejected', { code: 'WEBHOOK_SIGNATURE', verdict });
    throw new AppError(401, 'INVALID_SIGNATURE', `webhook signature ${verdict}`);
  }
  const n = parsePaymentEvent(req.body, createHash('sha256').update(raw).digest('hex'));
  if (!n) {
    webhooks.inc({ result: 'unhandled_type' });
    return { received: true, result: 'ignored' };
  }
  const result = await applyPayment(n);
  webhooks.inc({ result });
  if (result === 'unknown_order') throw new AppError(404, 'ORDER_NOT_FOUND', 'no such order');
  return { received: true, result };
});

app.get<{ Querystring: { store_id: string; product_id: string } }>('/internal/audit', async (req) => {
  const { rows } = await pool.query('SELECT status, count(*)::int AS orders, sum(qty)::int AS units FROM orders WHERE store_id = $1 AND product_id = $2 GROUP BY 1', [req.query.store_id, req.query.product_id]);
  return { by_status: Object.fromEntries(rows.map((r) => [r.status, { orders: r.orders, units: r.units }])) };
});
app.get('/internal/audit/all', async () => {
  const { rows } = await pool.query('SELECT status, count(*)::int AS orders FROM orders GROUP BY 1');
  return { by_status: Object.fromEntries(rows.map((r) => [r.status, r.orders])) };
});

await runConsumer({
  groupId: 'checkout-saga',
  topics: [TOPICS.reservations],
  producer,
  handle: async (events) => {
    const mine = events.filter((e) => e.type !== 'ReservationCreated');
    if (mine.length) await onInventoryEvents(mine);
  },
});
const stopWorker = startSagaWorker(provider);

onShutdown(async () => {
  stopWorker();
  stopRelay();
  await sleep(200);
  await producer.disconnect();
});
await start(app);
