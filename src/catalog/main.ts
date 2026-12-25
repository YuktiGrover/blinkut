import { createHash } from 'node:crypto';
import type { Consumer } from 'kafkajs';
import { sleep } from '../shared/context.ts';
import { migrate, pool, relaxedPool, tx } from '../shared/db.ts';
import { AppError } from '../shared/errors.ts';
import { TOPICS, type EventEnvelope } from '../shared/events.ts';
import { createApp, onShutdown, start } from '../shared/http.ts';
import { createProducer, ensureTopics, runConsumer } from '../shared/kafka.ts';
import { log } from '../shared/log.ts';
import { counter, histogram } from '../shared/metrics.ts';
import { createRedis } from '../shared/redis.ts';

const DDL = `
CREATE TABLE IF NOT EXISTS stores (store_id text PRIMARY KEY, name text NOT NULL, lat float8, lng float8, rev bigint NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS store_products (
  store_id text NOT NULL, product_id text NOT NULL, name text NOT NULL, price_paise int NOT NULL,
  available int NOT NULL, total int NOT NULL, version bigint NOT NULL, changed_at timestamptz NOT NULL,
  PRIMARY KEY (store_id, product_id)
);
CREATE TABLE IF NOT EXISTS sales_minutes (
  store_id text NOT NULL, product_id text NOT NULL, minute timestamptz NOT NULL, qty int NOT NULL,
  PRIMARY KEY (store_id, product_id, minute)
);
CREATE TABLE IF NOT EXISTS processed_events (event_id uuid PRIMARY KEY, at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS projection (id int PRIMARY KEY DEFAULT 1, generation int NOT NULL, started_at timestamptz NOT NULL DEFAULT now());
INSERT INTO projection (id, generation) VALUES (1, 1) ON CONFLICT DO NOTHING;
`;
await migrate(DDL);
await ensureTopics();
const producer = await createProducer();
const redis = createRedis({ commandTimeout: 200 });

const cacheHits = counter('catalog_cache_total', 'Catalog reads by the layer that answered', ['layer']);
const staleness = histogram('read_model_staleness_seconds', 'Stock change committed to visible in the read model', [], [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30]);

// ---------------------------------------------------------------- reads
interface Entry {
  rev: number;
  body: string;
  etag: string;
}
const TTL_SECONDS = 60;
const LOCAL_MS = 150;
const local = new Map<string, { e: Entry | null; at: number }>();
const loading = new Map<string, Promise<Entry | null>>();

/** Compare-and-set by revision: a slow reader can never overwrite a newer entry with an older one. */
const SET_IF_NEWER = `local cur = redis.call('HGET', KEYS[1], 'rev')
if cur and tonumber(cur) > tonumber(ARGV[1]) then return 0 end
redis.call('HSET', KEYS[1], 'rev', ARGV[1], 'body', ARGV[2]) redis.call('EXPIRE', KEYS[1], ARGV[3]) return 1`;
const cacheKey = (store: string) => `catalog:store:${store}`;
const entry = (rev: number, body: string): Entry => ({ rev, body, etag: `"${createHash('sha1').update(body).digest('base64url')}"` });

async function readDb(store: string): Promise<Entry | null> {
  // One statement, one snapshot: rev always matches the rows beside it.
  const { rows } = await pool.query(
    `SELECT s.rev, s.name AS store_name, s.lat, s.lng, coalesce(json_agg(json_build_object(
        'product_id', p.product_id, 'name', p.name, 'price_paise', p.price_paise, 'available', p.available, 'in_stock', p.available > 0,
        'updated_at', p.changed_at) ORDER BY p.product_id) FILTER (WHERE p.product_id IS NOT NULL), '[]') AS products
     FROM stores s LEFT JOIN store_products p USING (store_id) WHERE s.store_id = $1 GROUP BY s.store_id`,
    [store],
  );
  const r = rows[0];
  return r ? entry(r.rev, JSON.stringify({ store_id: store, store_name: r.store_name, lat: r.lat, lng: r.lng, revision: r.rev, products: r.products })) : null;
}

async function fill(store: string): Promise<Entry | null> {
  const e = await readDb(store);
  if (e) await redis.eval(SET_IF_NEWER, 1, cacheKey(store), e.rev, e.body, TTL_SECONDS).catch(() => {});
  return e;
}

async function load(store: string): Promise<Entry | null> {
  const [rev, body] = await redis.hmget(cacheKey(store), 'rev', 'body').catch(() => [null, null]);
  if (rev && body) {
    cacheHits.inc({ layer: 'redis' });
    return entry(Number(rev), body);
  }
  cacheHits.inc({ layer: 'database' });
  return fill(store);
}

/** memory (150 ms) -> Redis -> database, one flight per store, and the last good copy if all fail. */
async function getStore(store: string): Promise<{ e: Entry | null; stale: boolean }> {
  const hit = local.get(store);
  if (hit && Date.now() - hit.at < LOCAL_MS) {
    cacheHits.inc({ layer: 'memory' });
    return { e: hit.e, stale: false };
  }
  let p = loading.get(store);
  if (!p) {
    p = load(store).finally(() => loading.delete(store));
    loading.set(store, p);
  }
  try {
    const e = await p;
    if (e) local.set(store, { e, at: Date.now() });
    return { e, stale: false };
  } catch (err) {
    if (!hit) throw new AppError(503, 'CATALOG_UNAVAILABLE', 'catalog is unavailable', { retryAfter: 1 });
    cacheHits.inc({ layer: 'stale' });
    log.warn('serving stale catalog', { err, code: 'CATALOG_STALE', store_id: store });
    return { e: hit.e, stale: true };
  }
}

const app = createApp({ ready: () => pool.query('SELECT 1') });

app.get<{ Params: { storeId: string } }>('/api/stores/:storeId/products', async (req, reply) => {
  const { e, stale } = await getStore(req.params.storeId);
  if (!e) throw new AppError(404, 'STORE_NOT_FOUND', 'no such store');
  reply.header('etag', e.etag).header('cache-control', 'public, max-age=0, must-revalidate');
  if (stale) reply.header('warning', '110 - "response is stale"');
  if (req.headers['if-none-match'] === e.etag) return reply.code(304).send();
  return reply.type('application/json').send(e.body);
});

app.get<{ Querystring: { limit?: number; offset?: number } }>(
  '/api/stores',
  { schema: { querystring: { type: 'object', properties: { limit: { type: 'integer', minimum: 1, maximum: 500, default: 50 }, offset: { type: 'integer', minimum: 0, default: 0 } } } } },
  async (req) => ({ stores: (await pool.query('SELECT store_id, name, lat, lng FROM stores ORDER BY store_id LIMIT $1 OFFSET $2', [req.query.limit, req.query.offset])).rows }),
);

/** Bonus: how much to send, from the last 15 minutes of confirmed sales. */
app.get<{ Querystring: { store_id?: string; window_minutes?: number; cover_minutes?: number } }>(
  '/api/restock-suggestions',
  { schema: { querystring: { type: 'object', properties: { store_id: { type: 'string' }, window_minutes: { type: 'integer', minimum: 1, maximum: 1440, default: 15 }, cover_minutes: { type: 'integer', minimum: 1, maximum: 1440, default: 60 } } } } },
  async (req) => {
    const { store_id, window_minutes: w, cover_minutes: cover } = req.query;
    const { rows } = await pool.query(
      `SELECT v.store_id, v.product_id, p.name, p.available, v.units AS sold_in_window, round(v.units::numeric / $2, 2)::float8 AS units_per_minute,
         round(p.available / (v.units::numeric / $2), 1)::float8 AS minutes_until_empty,
         greatest(0, ceil(v.units::numeric * $3 / $2) - p.available)::int AS suggested_units
       FROM (SELECT store_id, product_id, sum(qty) AS units FROM sales_minutes WHERE minute > now() - make_interval(mins => $2) AND ($1::text IS NULL OR store_id = $1) GROUP BY 1, 2) v
       JOIN store_products p USING (store_id, product_id)
       WHERE ceil(v.units::numeric * $3 / $2) > p.available ORDER BY minutes_until_empty, suggested_units DESC LIMIT 100`,
      [store_id ?? null, w, cover],
    );
    return { window_minutes: w, cover_minutes: cover, suggestions: rows };
  },
);

// ---------------------------------------------------------------- projection
async function project(events: EventEnvelope[]): Promise<void> {
  const latest = new Map<string, EventEnvelope>();
  const sales: EventEnvelope[] = [];
  for (const e of events) {
    if (e.type === 'ReservationConfirmed') sales.push(e);
    if (e.type !== 'StockChanged') continue;
    const seen = latest.get(e.key);
    if (!seen || seen.data.version < e.data.version) latest.set(e.key, e);
  }
  const stock = [...latest.values()].sort((a, b) => (a.key < b.key ? -1 : 1));
  const stores = [...new Map(stock.map((e) => [e.data.store_id as string, e.data])).values()].sort((a, b) => (a.store_id < b.store_id ? -1 : 1));
  if (stock.length)
    await tx(async (c) => {
      await c.query(
        `INSERT INTO stores AS s (store_id, name, lat, lng, rev) SELECT id, n, a, o, 1 FROM unnest($1::text[], $2::text[], $3::float8[], $4::float8[]) AS t(id, n, a, o)
         ON CONFLICT (store_id) DO UPDATE SET name = excluded.name, lat = excluded.lat, lng = excluded.lng, rev = s.rev + 1`,
        [stores.map((s) => s.store_id), stores.map((s) => s.store_name), stores.map((s) => s.lat ?? null), stores.map((s) => s.lng ?? null)],
      );
      // The version guard makes this idempotent and immune to reordering and replays.
      await c.query(
        `INSERT INTO store_products AS sp SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::int[], $5::int[], $6::int[], $7::bigint[], $8::timestamptz[])
         ON CONFLICT (store_id, product_id) DO UPDATE SET name = excluded.name, price_paise = excluded.price_paise, available = excluded.available,
           total = excluded.total, version = excluded.version, changed_at = excluded.changed_at WHERE sp.version < excluded.version`,
        ['store_id', 'product_id', 'product_name', 'price_paise', 'available', 'total', 'version'].map((k) => stock.map((e) => e.data[k])).concat([stock.map((e) => e.occurred_at)]),
      );
    }, relaxedPool); // derived data: anything lost in a crash can be replayed
  // Write-through after commit. If this fails the entry's TTL bounds how long it can be behind.
  await Promise.all(stores.map((s) => fill(s.store_id).catch((err) => log.warn('cache refresh failed', { err, store_id: s.store_id }))));
  for (const e of stock) staleness.observe(Math.max(0, Date.now() - Date.parse(e.occurred_at)) / 1000);

  if (sales.length)
    // Adding is not naturally idempotent, so the dedupe row and the increment share a statement.
    await relaxedPool.query(
      `WITH new AS (INSERT INTO processed_events (event_id) SELECT DISTINCT unnest($1::uuid[]) ON CONFLICT DO NOTHING RETURNING event_id),
         ev AS (SELECT DISTINCT ON (id) * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::int[], $5::timestamptz[]) AS t(id, s, p, q, at))
       INSERT INTO sales_minutes AS m SELECT s, p, date_trunc('minute', at), sum(q) FROM ev JOIN new ON new.event_id = ev.id GROUP BY 1, 2, 3 ORDER BY 1, 2, 3
       ON CONFLICT (store_id, product_id, minute) DO UPDATE SET qty = m.qty + excluded.qty`,
      [sales.map((e) => e.event_id), sales.map((e) => e.data.store_id), sales.map((e) => e.data.product_id), sales.map((e) => e.data.qty), sales.map((e) => e.occurred_at)],
    );
}

/**
 * Replay: bump the generation and every replica rejoins under a fresh consumer group from offset 0.
 * Rows are marked version -1 rather than deleted, so reads keep working while events overwrite them.
 */
let generation = 0;
let consumers: Consumer[] = [];
async function follow(gen: number): Promise<void> {
  await Promise.all(consumers.map((c) => c.disconnect().catch(() => {})));
  const common = { producer, handle: project };
  consumers = await Promise.all([
    runConsumer({ ...common, groupId: `catalog-stock-g${gen}`, topics: [TOPICS.stock] }),
    runConsumer({ ...common, groupId: `catalog-sales-g${gen}`, topics: [TOPICS.reservations] }),
  ]);
  generation = gen;
  log.info('projection consuming', { generation: gen });
}
app.post('/internal/replay', async () => {
  const gen = await tx(async (c) => {
    await c.query('UPDATE store_products SET version = -1');
    await c.query('TRUNCATE sales_minutes, processed_events');
    return (await c.query('UPDATE projection SET generation = generation + 1, started_at = now() RETURNING generation')).rows[0].generation;
  });
  log.warn('read model replay started', { generation: gen, code: 'REPLAY' });
  return { generation: gen };
});
app.get('/internal/replay', async () => (await pool.query(`SELECT generation, started_at, (SELECT count(*) FROM store_products WHERE version = -1) AS rows_remaining, (SELECT count(*) FROM store_products) AS rows_total FROM projection`)).rows[0]);

await follow((await pool.query('SELECT generation FROM projection')).rows[0].generation);
let watching = true;
void (async () => {
  while (watching) {
    await sleep(1000);
    try {
      const g = (await pool.query('SELECT generation FROM projection')).rows[0].generation;
      if (g !== generation) await follow(g);
      if (Math.random() < 0.01) await pool.query(`DELETE FROM processed_events WHERE at < now() - interval '8 days'`);
    } catch (err) {
      log.warn('projection watcher failed', { err });
    }
  }
})();

onShutdown(async () => {
  watching = false;
  await Promise.all(consumers.map((c) => c.disconnect()));
  await producer.disconnect();
});
await start(app);
