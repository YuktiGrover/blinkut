import { randomUUID } from 'node:crypto';
import { Chaos } from '../shared/chaos.ts';
import { correlationId, sleep } from '../shared/context.ts';
import { int, str } from '../shared/env.ts';
import { AppError } from '../shared/errors.ts';
import { createApp, start } from '../shared/http.ts';
import { log } from '../shared/log.ts';
import { counter } from '../shared/metrics.ts';
import { createRedis } from '../shared/redis.ts';
import { signWebhook } from '../shared/signature.ts';

/**
 * Mock payment provider. Behaves like a real one on a bad day: answers later by webhook, sometimes
 * fails, sometimes loses the first delivery, sometimes delivers twice.
 * State is in Redis so a restart does not forget charges.
 */
const SECRET = str('WEBHOOK_SECRET', 'whsec_aiopen_r2_test');
const WEBHOOK_URL = str('WEBHOOK_URL', 'http://localhost:8080/api/payments/webhook');
const MIN = int('WEBHOOK_DELAY_MIN_MS', 200);
const MAX = int('WEBHOOK_DELAY_MAX_MS', 1500);
const TRANSIENT = Number(str('TRANSIENT_FAILURE_RATE', '0.05'));
const DECLINE = Number(str('DECLINE_RATE', '0.01'));
const LOST = Number(str('LOST_WEBHOOK_RATE', '0.03'));
const DUPLICATE = Number(str('DUPLICATE_WEBHOOK_RATE', '0.1'));
const DAY = 86_400;

const redis = createRedis({ commandTimeout: 2000 });
const chaos = new Chaos(redis, 'provider');
const deliveries = counter('provider_webhook_deliveries_total', 'Webhook deliveries', ['result']);

interface Payment {
  id: string;
  order_id: string;
  amount_paise: number;
  outcome: 'succeeded' | 'failed' | 'never';
  code?: string;
  retriable?: boolean;
  due: number;
  correlation_id: string;
}
interface Delivery {
  payment: Payment;
  tries: number;
  event_id: string;
}
const status = (p: Payment) => (p.outcome === 'never' || Date.now() < p.due ? 'pending' : p.outcome);

function decide(method: string, attempt: number): Pick<Payment, 'outcome' | 'code' | 'retriable'> {
  const declined = { outcome: 'failed', code: 'card_declined', retriable: false } as const;
  const flaky = { outcome: 'failed', code: 'processor_error', retriable: true } as const;
  switch (method) {
    case 'pm_success': return { outcome: 'succeeded' };
    case 'pm_decline': return declined;
    case 'pm_flaky': return attempt === 1 ? flaky : { outcome: 'succeeded' };
    case 'pm_timeout': return { outcome: 'never' };
  }
  const r = Math.random();
  return r < DECLINE ? declined : r < DECLINE + TRANSIENT ? flaky : { outcome: 'succeeded' };
}

const app = createApp({ ready: () => redis.ping() });

app.post<{ Body: { order_id: string; amount_paise: number; method: string; attempt: number } }>('/internal/payments', async (req, reply) => {
  await chaos.apply();
  const key = req.headers['idempotency-key'];
  if (typeof key !== 'string') throw new AppError(400, 'IDEMPOTENCY_KEY_REQUIRED', 'Idempotency-Key required');
  const b = req.body;
  const p: Payment = {
    id: `pay_${randomUUID()}`, order_id: b.order_id, amount_paise: b.amount_paise, ...decide(b.method, b.attempt),
    due: Date.now() + MIN + Math.random() * (MAX - MIN), correlation_id: correlationId() ?? 'none',
  };
  // First writer wins; a repeated key returns the original charge.
  const created = await redis.set(`prov:key:${key}`, JSON.stringify(p), 'EX', DAY, 'NX');
  if (!created) {
    const prior = JSON.parse((await redis.get(`prov:key:${key}`))!) as Payment;
    return { id: prior.id, status: status(prior), code: prior.code, retriable: prior.retriable };
  }
  const m = redis.multi().set(`prov:pay:${p.id}`, JSON.stringify(p), 'EX', DAY).rpush(`prov:order:${p.order_id}`, p.id).expire(`prov:order:${p.order_id}`, DAY);
  if (p.outcome !== 'never') {
    const d: Delivery = { payment: p, tries: 0, event_id: `evt_${randomUUID()}` };
    m.zadd('prov:due', p.due, JSON.stringify(d));
    if (Math.random() < DUPLICATE) m.zadd('prov:due', p.due + 50, JSON.stringify({ ...d, dup: true }));
  }
  await m.exec();
  log.info('charge accepted', { order_id: p.order_id, payment_id: p.id });
  return reply.code(202).send({ id: p.id, status: 'pending' });
});

app.get<{ Params: { key: string } }>('/internal/payments/:key', async (req) => {
  await chaos.apply();
  const v = await redis.get(`prov:key:${req.params.key}`);
  if (!v) throw new AppError(404, 'NOT_FOUND', 'no such payment');
  const p = JSON.parse(v) as Payment;
  return { id: p.id, status: status(p), code: p.code, retriable: p.retriable };
});

app.post<{ Body: { payment_id: string } }>('/internal/refunds', async (req) => {
  await chaos.apply();
  if (!(await redis.exists(`prov:pay:${req.body.payment_id}`))) throw new AppError(404, 'NOT_FOUND', 'no such payment');
  await redis.set(`prov:refund:${req.body.payment_id}`, '1', 'EX', DAY);
  return { payment_id: req.body.payment_id, status: 'refunded' };
});

/** Net captures per order: anything above 1 would be a double charge. */
app.get<{ Params: { orderId: string } }>('/internal/ledger/:orderId', async (req) => {
  const ids = await redis.lrange(`prov:order:${req.params.orderId}`, 0, -1);
  const out = await Promise.all(ids.map(async (id) => {
    const p = JSON.parse((await redis.get(`prov:pay:${id}`))!) as Payment;
    return { id, status: status(p), refunded: Boolean(await redis.exists(`prov:refund:${id}`)) };
  }));
  return { payments: out, captured: out.filter((p) => p.status === 'succeeded').length, refunded: out.filter((p) => p.refunded).length };
});

async function deliver(d: Delivery): Promise<void> {
  const p = d.payment;
  let ok = false;
  if (d.tries === 0 && Math.random() < LOST) deliveries.inc({ result: 'lost' });
  else {
    const body = JSON.stringify({
      id: d.event_id, type: `payment.${p.outcome}`, created: Math.floor(Date.now() / 1000),
      data: { payment_id: p.id, order_id: p.order_id, amount_paise: p.amount_paise, status: p.outcome, code: p.code, retriable: p.retriable },
    });
    try {
      const res = await fetch(WEBHOOK_URL, { method: 'POST', headers: { 'content-type': 'application/json', 'x-signature': signWebhook(SECRET, body), 'x-correlation-id': p.correlation_id }, body, signal: AbortSignal.timeout(5000) });
      await res.arrayBuffer();
      ok = res.ok || res.status === 404;
      deliveries.inc({ result: ok ? 'delivered' : 'rejected' });
      if (ok) log.info(`webhook delivered: ${p.outcome}`, { order_id: p.order_id, correlation_id: p.correlation_id });
      if (!ok) log.warn('webhook not accepted', { code: 'WEBHOOK_NOT_ACCEPTED', status: res.status, order_id: p.order_id, correlation_id: p.correlation_id });
    } catch (err) {
      deliveries.inc({ result: 'error' });
      log.warn('webhook delivery failed', { err, code: 'WEBHOOK_DELIVERY_FAILED', order_id: p.order_id, correlation_id: p.correlation_id });
    }
  }
  if (!ok && d.tries < 8) await redis.zadd('prov:due', Date.now() + 1000 * 2 ** d.tries, JSON.stringify({ ...d, tries: d.tries + 1 }));
}

const TAKE = `local x = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 200)
if #x > 0 then redis.call('ZREM', KEYS[1], unpack(x)) end return x`;
let active = 0;
void (async () => {
  for (;;) {
    try {
      const due = active < 400 ? ((await redis.eval(TAKE, 1, 'prov:due', Date.now())) as string[]) : [];
      for (const d of due) {
        active++;
        void deliver(JSON.parse(d)).catch((err) => log.warn('delivery lost', { err })).finally(() => active--);
      }
      if (due.length < 200) await sleep(20);
    } catch (err) {
      log.warn('delivery loop failed', { err });
      await sleep(500);
    }
  }
})();

await start(app);
