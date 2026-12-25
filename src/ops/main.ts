import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { readFileSync } from 'node:fs';
import type { FastifyRequest } from 'fastify';
import { safeEqual } from '../shared/auth.ts';
import { migrate, pool } from '../shared/db.ts';
import { bool, str } from '../shared/env.ts';
import { AppError } from '../shared/errors.ts';
import { createApp, start } from '../shared/http.ts';
import { log, type LogRecord } from '../shared/log.ts';
import { createRedis } from '../shared/redis.ts';
import { Upstream } from '../shared/upstream.ts';
import { ask } from './analyst.ts';
import { DDL, ingest, prune, search, trace } from './logs.ts';
import { buildMcp } from './mcp.ts';
import { range } from './prom.ts';

const OPS_TOKEN = str('OPS_TOKEN', 'dev-ops-token');
await migrate(DDL);
setInterval(() => void prune().catch(() => {}), 600_000).unref();

const light = { timeoutMs: 15_000, maxInflight: 20, connections: 4 };
const inventory = new Upstream('inventory', str('INVENTORY_URL', 'http://localhost:8082'), light);
const checkout = new Upstream('checkout', str('CHECKOUT_URL', 'http://localhost:8083'), light);
const catalog = new Upstream('catalog', str('CATALOG_URL', 'http://localhost:8081'), light);
const redis = createRedis();
const audit = async () => ({
  inventory: (await inventory.request('GET', '/internal/audit/all')).json(),
  orders: (await checkout.request('GET', '/internal/audit/all')).json(),
});

const app = createApp({ ready: () => pool.query('SELECT 1') });
app.post<{ Body: { logs: LogRecord[] } }>('/internal/logs', async (req, reply) => {
  await ingest(req.body.logs);
  return reply.code(204).send();
});

const page = readFileSync(new URL('./dashboard.html', import.meta.url), 'utf8');
app.get('/ops', async (_req, reply) => reply.header('content-security-policy', "default-src 'self' 'unsafe-inline'; frame-ancestors 'none'").type('text/html').send(page));

app.addHook('onRequest', (req: FastifyRequest, _reply, done) => {
  if (!req.url.startsWith('/ops/')) return done();
  const t = /^Bearer (.+)$/i.exec(req.headers.authorization ?? '')?.[1];
  done(t && safeEqual(t, OPS_TOKEN) ? undefined : new AppError(401, 'UNAUTHENTICATED', 'send the ops token as a Bearer token'));
});

const REQ = 'http_request_duration_seconds_count';
const p95 = (m: string, by: string, f = '') => `histogram_quantile(0.95, sum by (le${by && `, ${by}`}) (rate(${m}_bucket${f}[30s])))`;
const PANELS: Record<string, string> = {
  rate: `sum by (service) (rate(${REQ}{service=~"gateway|catalog|inventory|checkout"}[30s]))`,
  errors: `label_replace(sum(rate(${REQ}{status=~"5.."}[30s])) or vector(0), "k", "Errors (5xx)", "", "") or label_replace(sum(rate(${REQ}{service="gateway",status="429"}[30s])) or vector(0), "k", "Shed (429)", "", "")`,
  latency: p95('http_request_duration_seconds', 'route', '{route=~"/api/cart/reserve|/api/checkout|/api/orders/:id|/api/stores/:storeId/products"}'),
  orders: 'sum by (status) (rate(orders_total{status=~"PENDING_PAYMENT|CONFIRMED|CANCELLED|REFUNDED"}[30s]))',
  pipeline: `label_replace(${p95('read_model_staleness_seconds', '')}, "k", "Read model behind stock", "", "") or label_replace(${p95('event_delivery_delay_seconds', '', '{group="inventory-settlement"}')}, "k", "Order to inventory", "", "")`,
  reserve: `sum by (outcome) (rate(inventory_operations_total{kind="reserve",outcome=~"reserved|SOLD_OUT"}[30s]))`,
};
app.get<{ Querystring: { minutes?: number } }>('/ops/api/metrics', { schema: { querystring: { type: 'object', properties: { minutes: { type: 'integer', minimum: 5, maximum: 1440, default: 15 } } } } }, async (req) => {
  const to = new Date();
  const from = new Date(to.getTime() - req.query.minutes! * 60_000);
  const step = Math.max(5, Math.round((req.query.minutes! * 60) / 180));
  const out = await Promise.all(Object.entries(PANELS).map(async ([k, q]) => [k, await range(q, from, to, step)] as const));
  return { from, to, panels: Object.fromEntries(out) };
});
app.get('/ops/api/audit', audit);
app.get<{ Querystring: { minutes?: string; service?: string; level?: string; code?: string; text?: string } }>('/ops/api/logs', async (req) => {
  const { minutes, ...q } = req.query;
  return { logs: await search({ from: new Date(Date.now() - Number(minutes ?? 15) * 60_000), to: new Date(), ...q }) };
});
app.get<{ Params: { id: string } }>('/ops/api/trace/:id', async (req) => ({ logs: await trace(req.params.id) }));
app.post<{ Body: { question: string } }>('/ops/api/ask', { schema: { body: { type: 'object', required: ['question'], properties: { question: { type: 'string', minLength: 3, maxLength: 500 } } } } }, async (req) => ask(req.body.question));

app.post('/ops/api/replay', async () => (await catalog.request('POST', '/internal/replay', { body: {} })).json());
app.get('/ops/api/replay', async () => (await catalog.request('GET', '/internal/replay')).json());

if (bool('CHAOS_ENABLED'))
  app.post<{ Body: { target: 'inventory' | 'provider'; slow_ms?: number; error_rate?: number; seconds: number } }>(
    '/ops/api/chaos',
    { schema: { body: { type: 'object', required: ['target', 'seconds'], properties: { target: { enum: ['inventory', 'provider'] }, slow_ms: { type: 'integer', minimum: 0, maximum: 30_000 }, error_rate: { type: 'number', minimum: 0, maximum: 1 }, seconds: { type: 'integer', minimum: 1, maximum: 600 } } } } },
    async (req) => {
      const { target, seconds, ...fault } = req.body;
      await redis.set(`chaos:${target}`, JSON.stringify(fault), 'EX', seconds);
      // stdout only: the copilot has to find this from symptoms, not from a confession in the logs.
      process.stdout.write(`${JSON.stringify({ msg: 'fault injected', target, seconds, ...fault })}\n`);
      return { target, seconds, ...fault };
    },
  );

app.route({
  method: ['GET', 'POST', 'DELETE'],
  url: '/ops/mcp',
  handler: async (req, reply) => {
    const server = buildMcp(audit);
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined });
    reply.hijack();
    reply.raw.on('close', () => void server.close());
    try {
      await server.connect(transport);
      await transport.handleRequest(req.raw, reply.raw, req.body);
    } catch (err) {
      log.error('mcp request failed', { err });
      if (!reply.raw.headersSent) reply.raw.writeHead(500).end();
    }
  },
});
await start(app);
