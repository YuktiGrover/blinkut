import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, test } from 'node:test';
import { ADMIT } from '../../src/gateway/admission.ts';
import { call, checkout, compose, ops, reaches, reserve, setup, sleep, sql, until, OPS, BASE } from '../helpers.ts';

const seen = async (store: string) => (await call('GET', `/api/stores/${store}/products`)).body.products?.[0]?.available;
after(async () => {
  await ops('POST', 'chaos', { target: 'inventory', slow_ms: 0, seconds: 1 });
});

test('the read model follows inventory within two seconds, with working ETags', async () => {
  const d = await setup(10);
  await until('first projection', async () => (await seen(d.store_id)) === 10, 2000);
  await reserve(d, 0, { qty: 3 });
  await until('the reserve to show', async () => (await seen(d.store_id)) === 7, 2000);
  const r = await call('GET', `/api/stores/${d.store_id}/products`);
  assert.equal((await fetch(`${BASE}/api/stores/${d.store_id}/products`, { headers: { 'if-none-match': r.headers.get('etag')! } })).status, 304);
});

test('replay rebuilds a corrupted read model from events, without taking reads down', async () => {
  const d = await setup(42);
  await until('projection', async () => (await seen(d.store_id)) === 42);
  sql('catalog', `UPDATE store_products SET available = 999 WHERE store_id = '${d.store_id}'`);
  compose('exec', '-T', 'redis', 'redis-cli', 'DEL', `catalog:store:${d.store_id}`);
  await until('the corruption to show', async () => (await seen(d.store_id)) === 999);
  await ops('POST', 'replay');
  await until('the rebuild', async () => {
    const v = await seen(d.store_id);
    assert.ok(v === 999 || v === 42, 'reads never fail or go empty during replay');
    return v === 42;
  }, 30_000);
  await until('every row to be rebuilt', async () => (await ops('GET', 'replay')).body.rows_remaining === 0, 30_000);
});

test('waiting room: order is kept, hammering does not help, and it drains at the set rate', () => {
  const p = `test:${randomUUID()}`;
  const admit = (user: string) => compose('exec', '-T', 'redis', 'redis-cli', 'EVAL', ADMIT, '3', `rl:${p}:${user}`, `wr:{${p}}`, `wr:{${p}}:tickets`, '1000', '1000', '0.2', '2', user).trim().split('\n').map(Number);
  assert.equal(admit('a')[0], 0);
  assert.equal(admit('b')[0], 0);
  const c = admit('c');
  const d = admit('d');
  assert.equal(c[0], 2);
  assert.ok(d[2]! > c[2]!, 'later arrivals are further back');
  const again = admit('d');
  assert.ok(again[2]! <= d[2]! && again[0] === 2, 'retrying neither loses nor improves the place');
  let verdict = 2;
  for (const end = Date.now() + 10_000; verdict === 2 && Date.now() < end; ) verdict = admit('c')[0]!;
  assert.equal(verdict, 0, 'c gets in once the line moves');
});

test('per-user limit answers 429 with Retry-After and leaves other users alone', async () => {
  const d = await setup(1000, 2);
  const all = await Promise.all(Array.from({ length: 250 }, () => reserve(d)));
  const limited = all.filter((r) => r.status === 429);
  assert.ok(limited.length > 0);
  assert.ok(limited.every((r) => Number(r.headers.get('retry-after')) >= 1));
  assert.equal((await reserve(d, 1)).status, 201);
});

test('degradation: with inventory stuck, the catalog is fast, reserves fail cleanly, and it recovers', async () => {
  const d = await setup(500, 60);
  await until('projection', async () => (await seen(d.store_id)) === 500);
  await ops('POST', 'chaos', { target: 'inventory', slow_ms: 20_000, seconds: 12 });
  await sleep(1000);
  const reserves = Promise.all(d.users.map((_, i) => reserve(d, i)));
  const times: number[] = [];
  for (let i = 0; i < 100; i++) {
    const t = performance.now();
    assert.equal((await call('GET', `/api/stores/${d.store_id}/products`)).status, 200);
    times.push(performance.now() - t);
  }
  assert.ok(times.sort((a, b) => a - b)[95]! < 200, `catalog p95 was ${times[95]} ms`);
  const r = await reserves;
  assert.ok(r.every((x) => x.status === 503 || x.status === 429), JSON.stringify(r.map((x) => x.status)));
  assert.ok(r.every((x) => x.headers.get('retry-after')));
  await until('recovery', async () => (await reserve(d, 59)).status === 201, 60_000);
});

test('poison events go to the DLQ, the flow continues, and replay works', async () => {
  const dlq = (...a: string[]) => compose('exec', '-T', 'ops', 'node', 'scripts/dlq.ts', ...a);
  const count = () => Number(/(\d+) dead-lettered/.exec(dlq('list'))![1]);
  const before = count();
  dlq('inject', 'orders');
  await until('the event to be parked by both consumer groups', async () => count() >= before + 2, 20_000);
  const d = await setup(1);
  const id = (await checkout(d, (await reserve(d)).body.reservation_id, 'k', 'pm_success')).body.id;
  await reaches(d, id, 'CONFIRMED');
  assert.match(dlq('replay', 'orders'), /[1-9]\d* event\(s\) replayed/);
  assert.match(dlq('replay', 'orders'), /event\(s\) replayed/);
});

test('bonus: the nearest store with stock fulfils, and sales velocity drives restock advice', async () => {
  const product_id = `near-${randomUUID().slice(0, 6)}`;
  const d = await setup(0, 1, { store_id: 'store-010', product_id });
  await setup(5, 1, { store_id: 'store-300', product_id });
  await setup(5, 1, { store_id: 'store-011', product_id });
  assert.equal((await reserve(d)).status, 409);
  const r = await reserve(d, 0, { fallback: 'nearest', qty: 4 }, { 'idempotency-key': 'n' });
  assert.equal(r.status, 201);
  assert.equal(r.body.store_id, 'store-011');
  assert.equal((await reserve(d, 0, { fallback: 'nearest', qty: 4 }, { 'idempotency-key': 'n' })).body.reservation_id, r.body.reservation_id);
  const id = (await checkout(d, r.body.reservation_id, 'k', 'pm_success')).body.id;
  await reaches(d, id, 'CONFIRMED');
  const s = await until('a suggestion', async () => (await call('GET', '/api/restock-suggestions?store_id=store-011')).body.suggestions.find((x: any) => x.product_id === product_id));
  assert.equal(s.sold_in_window, 4);
  assert.equal(s.suggested_units, 15);
});

test('one correlation id follows an order through every service', async () => {
  const d = await setup(1);
  const cid = `trace-${randomUUID()}`;
  const rid = (await reserve(d)).body.reservation_id;
  const o = await call('POST', '/api/checkout', { token: d.users[0]!.token, body: { reservation_id: rid, payment_method: 'pm_success' }, headers: { 'idempotency-key': 'k', 'x-correlation-id': cid } });
  assert.equal(o.headers.get('x-correlation-id'), cid);
  await reaches(d, o.body.id, 'CONFIRMED');
  await until('logs from all five services', async () => {
    const logs = (await ops('GET', `trace/${cid}`)).body.logs as { service: string }[];
    return ['gateway', 'checkout', 'provider', 'inventory', 'notifier'].every((s) => logs.some((l) => l.service === s));
  });
});

test('the MCP server lists its tools and answers over HTTP', async () => {
  const { Client } = await import('@modelcontextprotocol/sdk/client/index.js');
  const { StreamableHTTPClientTransport } = await import('@modelcontextprotocol/sdk/client/streamableHttp.js');
  const c = new Client({ name: 'test', version: '1' });
  await c.connect(new StreamableHTTPClientTransport(new URL(`${BASE}/ops/mcp`), { requestInit: { headers: { authorization: `Bearer ${OPS}` } } }) as any);
  assert.deepEqual((await c.listTools()).tools.map((t) => t.name).sort(), ['audit_stock', 'explain_incident', 'query_metrics', 'search_logs', 'trace_request']);
  const r = (await c.callTool({ name: 'audit_stock', arguments: {} })) as any;
  assert.equal(JSON.parse(r.content[0].text).inventory.oversold, 0);
  await c.close();
});
