import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import type { FastifyReply, FastifyRequest } from 'fastify';
import { requireUser, signToken } from '../shared/auth.ts';
import { sleep } from '../shared/context.ts';
import { bool, int, str } from '../shared/env.ts';
import { AppError, overloaded } from '../shared/errors.ts';
import { createApp, start } from '../shared/http.ts';
import { log } from '../shared/log.ts';
import { counter, gauge } from '../shared/metrics.ts';
import { createRedis } from '../shared/redis.ts';
import { Upstream, type UpstreamResponse } from '../shared/upstream.ts';
import { Admission } from './admission.ts';
import { AdaptiveLimiter } from './limiter.ts';

const JWT_SECRET = str('JWT_SECRET', 'dev-jwt-secret');
const SOLD_OUT_MS = 250;

// Separate pools per downstream: a stuck inventory cannot use up the capacity checkout needs.
const inventory = new Upstream('inventory', str('INVENTORY_URL', 'http://localhost:8082'), { timeoutMs: 5000, maxInflight: 2000, connections: 256 });
const orders = new Upstream('checkout', str('CHECKOUT_URL', 'http://localhost:8083'), { timeoutMs: 8000, maxInflight: 1500, connections: 256 });

const redis = createRedis({ commandTimeout: 1000 });
const admission = new Admission(redis, {
  userRate: int('USER_RATE', 20), userBurst: int('USER_BURST', 100),
  productRate: int('WAITING_ROOM_RATE', 1500), productBurst: int('WAITING_ROOM_BURST', 3000),
});

const shed = counter('requests_shed_total', 'Requests refused early', ['reason']);
const loop = monitorEventLoopDelay({ resolution: 10 });
loop.enable();
let lagMs = 0;
const lagGauge = gauge('gateway_loop_lag_ms', 'Event loop delay, p90 over the last half second');
setInterval(() => {
  lagMs = loop.percentile(90) / 1e6 - 10;
  lagGauge.set(Math.max(0, lagMs));
  loop.reset();
}, 500).unref();
const MAX_LAG_MS = int('MAX_LOOP_LAG_MS', 250);

const limiter = new AdaptiveLimiter({
  min: 10, max: int('MAX_INFLIGHT_RESERVE', 1200),
  targets: { inventory: int('TARGET_RESERVE_MS', 250), checkout: int('TARGET_CHECKOUT_MS', 500) },
});
const limitGauge = gauge('reserve_limit', 'Reserves this gateway currently allows in flight');
setInterval(() => {
  limiter.adjust();
  limitGauge.set(limiter.limit);
}, 250).unref();

const app = createApp();
const user = (req: FastifyRequest) => requireUser(JWT_SECRET, req.headers.authorization);
const pass = (reply: FastifyReply, r: UpstreamResponse) => {
  for (const h of ['retry-after', 'idempotency-replayed']) if (r.headers[h]) reply.header(h, r.headers[h] as string);
  return reply.code(r.status).type('application/json').send(r.body);
};
const id = { type: 'string', minLength: 1, maxLength: 100 } as const;

/** Sold-out answers are remembered briefly. A stale one only delays a sale, it can never oversell. */
const soldOut = new Map<string, number>();
setInterval(() => {
  const now = Date.now();
  for (const [k, until] of soldOut) if (until < now) soldOut.delete(k);
}, 1000).unref();

app.post('/api/auth/guest', async () => {
  const uid = `u_${randomUUID()}`;
  return { user_id: uid, token: signToken(JWT_SECRET, uid) };
});

app.post<{ Body: { store_id: string; product_id: string; qty?: number; fallback?: string } }>(
  '/api/cart/reserve',
  {
    schema: {
      body: { type: 'object', required: ['store_id', 'product_id'], properties: { store_id: id, product_id: id, qty: { type: 'integer', minimum: 1, maximum: 100, default: 1 }, fallback: { enum: ['nearest'] } } },
    },
  },
  async (req, reply) => {
    const uid = user(req);
    // Under pressure refuse new carts first; checkouts and webhooks carry money and keep flowing.
    if (lagMs > MAX_LAG_MS) {
      shed.inc({ reason: 'event_loop' });
      throw overloaded('OVERLOADED', 'we are very busy, retry shortly');
    }
    const { store_id, product_id, fallback } = req.body;
    const key = `${store_id}:${product_id}`;
    if (!fallback && (soldOut.get(key) ?? 0) > Date.now()) {
      shed.inc({ reason: 'sold_out_cache' });
      throw new AppError(409, 'SOLD_OUT', 'sold out', { extra: { available: 0 } });
    }
    const v = await admission.admit(uid, key);
    if (v.kind === 'user_limited') {
      shed.inc({ reason: 'user_limit' });
      throw overloaded('RATE_LIMITED', 'too many requests', v.waitMs / 1000);
    }
    if (v.kind === 'waiting') {
      shed.inc({ reason: 'waiting_room' });
      throw overloaded('WAITING_ROOM', 'you are in line for this product; retry after the given delay to keep your place', v.waitMs / 1000, { position: v.position, estimated_wait_ms: v.waitMs });
    }
    if (!limiter.tryAcquire()) {
      shed.inc({ reason: 'backpressure' });
      // Jitter, so that everyone turned away now does not come back in the same second.
      throw overloaded('OVERLOADED', 'we are very busy, retry shortly', 1 + Math.random() * 3);
    }
    const idem = req.headers['idempotency-key'];
    const started = performance.now();
    let r: UpstreamResponse;
    try {
      r = await inventory.request('POST', '/internal/reserve', {
        body: req.body,
        affinity: key,
        headers: { 'x-user-id': uid, ...(typeof idem === 'string' && { 'idempotency-key': idem }) },
      });
    } finally {
      limiter.release();
      limiter.observe('inventory', performance.now() - started);
    }
    if (r.status === 409 && !fallback && r.json().error?.available === 0) soldOut.set(key, Date.now() + SOLD_OUT_MS);
    return pass(reply, r);
  },
);

app.delete<{ Params: { id: string } }>('/api/cart/reservations/:id', async (req, reply) =>
  pass(reply, await inventory.request('DELETE', `/internal/reservations/${encodeURIComponent(req.params.id)}`, { headers: { 'x-user-id': user(req) } })));

app.get<{ Params: { storeId: string; productId: string } }>('/api/waiting-room/:storeId/:productId', async (req) =>
  admission.position(user(req), `${req.params.storeId}:${req.params.productId}`));

app.post('/api/checkout', async (req, reply) => {
  const uid = user(req);
  const key = req.headers['idempotency-key'];
  const started = performance.now();
  const r = await orders.request('POST', '/internal/checkout', { body: req.body, headers: { 'x-user-id': uid, ...(typeof key === 'string' && { 'idempotency-key': key }) } });
  limiter.observe('checkout', performance.now() - started);
  if (r.status >= 500) log.warn('checkout failed', { status: r.status, code: r.json().error?.code });
  else log.info('checkout answered', { status: r.status, order_id: r.json().id });
  return pass(reply, r);
});

app.get<{ Params: { id: string } }>('/api/orders/:id', async (req, reply) =>
  pass(reply, await orders.request('GET', `/internal/orders/${encodeURIComponent(req.params.id)}`, { headers: { 'x-user-id': user(req) } })));

// The signature covers the raw bytes, so they are forwarded untouched. Checkout verifies them.
app.post('/api/payments/webhook', async (req, reply) => {
  const sig = req.headers['x-signature'];
  return pass(reply, await orders.request('POST', '/internal/payments/webhook', { raw: req.rawBody ?? Buffer.from(''), headers: typeof sig === 'string' ? { 'x-signature': sig } : {} }));
});

if (bool('EVAL_HOOKS')) {
  log.warn('eval hooks are enabled');
  app.post<{ Body: { store_id: string; product_id: string; stock: number; users?: number } }>(
    '/api/eval/setup',
    {
      schema: {
        body: { type: 'object', required: ['store_id', 'product_id', 'stock'], properties: { store_id: id, product_id: id, stock: { type: 'integer', minimum: 0, maximum: 10_000_000 }, users: { type: 'integer', minimum: 0, maximum: 100_000, default: 1 } } },
      },
    },
    async (req) => {
      const { store_id, product_id, stock, users } = req.body;
      const r = await inventory.request('POST', '/internal/setup', { body: { store_id, product_id, stock } });
      if (r.status !== 200) throw new AppError(502, 'SETUP_FAILED', r.body.toString());
      const run = randomUUID().slice(0, 8);
      await sleep(SOLD_OUT_MS + 50); // let every gateway forget an earlier "sold out"
      return {
        store_id, product_id, stock,
        users: Array.from({ length: users! }, (_, i) => {
          const uid = `eval_${run}_${i}`;
          return { id: uid, token: signToken(JWT_SECRET, uid) };
        }),
      };
    },
  );
  /** Answers "did we oversell?" from the ledgers of both services. */
  app.get<{ Querystring: { store_id?: string; product_id?: string } }>('/api/eval/audit', async (req) => {
    const { store_id, product_id } = req.query;
    const q = store_id && product_id ? `?${new URLSearchParams({ store_id, product_id })}` : '/all';
    const [inv, ord] = await Promise.all([inventory.request('GET', `/internal/audit${q}`), orders.request('GET', `/internal/audit${q}`)]);
    if (inv.status !== 200) throw new AppError(inv.status, 'AUDIT_FAILED', inv.json().error?.message ?? 'audit failed');
    return { inventory: inv.json(), orders: ord.json() };
  });
}

const openapi = readFileSync(new URL('../../contracts/openapi.yaml', import.meta.url), 'utf8');
app.get('/openapi.yaml', async (_req, reply) => reply.type('text/yaml').send(openapi));

// The demos on the page use the eval hooks, so they are left out when those are off.
const page = readFileSync(new URL('./home.html', import.meta.url), 'utf8');
const home = bool('EVAL_HOOKS') ? page : page.replace(/<div class="demos"[\s\S]*?<\/section>\n<\/div>\n/, '').replace(/<script>[\s\S]*<\/script>/, '');
app.get('/', async (_req, reply) =>
  reply.header('content-security-policy', "default-src 'self' 'unsafe-inline'; img-src data:; frame-ancestors 'none'").type('text/html').send(home));

await start(app);
