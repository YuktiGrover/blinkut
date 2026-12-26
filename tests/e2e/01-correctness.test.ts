import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { signWebhook } from '../../src/shared/signature.ts';
import { audit, call, checkout, internal, order, reaches, reserve, SECRET, setup, sleep, sql, until, type Drop } from '../helpers.ts';

const webhook = (body: unknown, o: { secret?: string; t?: number } = {}) => {
  const raw = JSON.stringify(body);
  return call('POST', '/api/payments/webhook', { raw, headers: { 'x-signature': signWebhook(o.secret ?? SECRET, raw, o.t) } });
};
const ledger = (orderId: string) => internal(`http://provider:8080/internal/ledger/${orderId}`);

test('contract: status codes and shapes the brief fixes', async () => {
  const d = await setup(3);
  assert.deepEqual(Object.keys(d.users[0]!).sort(), ['id', 'token']);
  assert.equal((await call('POST', '/api/cart/reserve', { body: { store_id: d.store_id, product_id: d.product_id, qty: 1 } })).status, 401);
  assert.equal((await reserve(d, 0, { qty: 0 })).status, 400);
  assert.equal((await reserve(d, 0, { qty: -1 })).status, 400);
  assert.equal((await reserve(d, 0, { product_id: 'nope' })).status, 404);
  const over = await reserve(d, 0, { qty: 4 });
  assert.equal(over.status, 409);
  assert.equal(over.body.error.available, 3);
  const r = await reserve(d);
  assert.equal(r.status, 201);
  assert.ok(r.body.reservation_id);
  assert.equal((await call('POST', '/api/checkout', { token: d.users[0]!.token, body: { reservation_id: r.body.reservation_id } })).status, 400, 'Idempotency-Key is required');
  assert.equal((await checkout(d, randomUUID())).status, 404);
  assert.equal((await call('GET', `/internal/audit/all`)).status, 404, 'internal routes stay internal');
  assert.equal((await call('GET', '/ops/api/audit')).status, 401);
  const home = await call('GET', '/');
  assert.equal(home.status, 200, 'the home page is public');
  assert.match(home.body, /Place an order/);
});

test('zero oversell: 3,000 concurrent reserves for 100 units', async () => {
  const d = await setup(100, 1000);
  const results = await Promise.all(Array.from({ length: 3000 }, async (_, i) => {
    for (;;) {
      const r = await reserve(d, i % 1000);
      if (r.status !== 429) return r;
      await sleep(Number(r.headers.get('retry-after')) * 1000);
    }
  }));
  const count = (s: number) => results.filter((r) => r.status === s).length;
  assert.equal(count(201), 100, 'every unit sold, none twice');
  assert.equal(count(409), 2900);
  assert.equal(new Set(results.filter((r) => r.status === 201).map((r) => r.body.reservation_id)).size, 100);
  const a = (await audit(d)).inventory;
  assert.deepEqual([a.available, a.reserved, a.oversold, a.consistent], [0, 100, 0, true]);
});

test('zero oversell with mixed quantities, releases and re-reserves racing', async () => {
  const d = await setup(50, 200);
  await Promise.all(d.users.map(async (u, i) => {
    const r = await reserve(d, i, { qty: 1 + (i % 4) });
    if (r.status === 201 && i % 2) await call('DELETE', `/api/cart/reservations/${r.body.reservation_id}`, { token: u.token });
    await reserve(d, i);
  }));
  const a = (await audit(d)).inventory;
  assert.equal(a.consistent, true);
  assert.equal(a.oversold, 0);
  assert.ok(a.available >= 0 && a.available + a.reserved === 50);
});

test('the database itself refuses to oversell', async () => {
  const d = await setup(1);
  assert.throws(() => sql('inventory', `UPDATE stock SET available = -1, reserved = 2 WHERE store_id = '${d.store_id}'`), /available_check|violates check/);
});

test('reserve is idempotent when given a key', async () => {
  const d = await setup(10);
  const all = await Promise.all(Array.from({ length: 20 }, () => reserve(d, 0, {}, { 'idempotency-key': 'same' })));
  assert.equal(new Set(all.map((r) => r.body.reservation_id)).size, 1);
  assert.equal((await audit(d)).inventory.reserved, 1);
  assert.equal((await reserve(d, 0, { qty: 2 }, { 'idempotency-key': 'same' })).status, 422);
});

test('checkout: 30 concurrent calls make one order and one charge', async () => {
  const d = await setup(5, 2);
  const rid = (await reserve(d)).body.reservation_id;
  const all = await Promise.all(Array.from({ length: 30 }, (_, i) => checkout(d, rid, i % 2 ? 'k1' : 'k2', 'pm_success')));
  assert.ok(all.every((r) => r.status === 201), JSON.stringify(all.find((r) => r.status !== 201)?.body));
  const ids = new Set(all.map((r) => r.body.id));
  assert.equal(ids.size, 1);
  const id = [...ids][0]!;
  await reaches(d, id, 'CONFIRMED');
  assert.equal((await checkout(d, rid, 'k1', 'pm_success')).body.id, id, 'still the same order after it is final');
  assert.equal((await checkout(d, randomUUID(), 'k1')).status, 422, 'key reuse with a different body');
  assert.equal(ledger(id).captured, 1);
  assert.equal((await audit(d)).inventory.sold, 1);
  assert.equal((await order(d, id, 1)).status, 404, "another user cannot see it");
  assert.equal((await checkout(d, rid, 'other', undefined, 1)).status, 404, "another user cannot buy it");
});

test('webhooks: bad, stale and missing signatures are refused', async () => {
  const body = { id: 'e', type: 'payment.succeeded', data: { order_id: randomUUID() } };
  assert.equal((await webhook(body, { secret: 'wrong' })).status, 401);
  assert.equal((await webhook(body, { t: Math.floor(Date.now() / 1000) - 3600 })).status, 401);
  assert.equal((await call('POST', '/api/payments/webhook', { body })).status, 401);
  assert.equal((await webhook(body)).status, 404, 'valid signature, unknown order');
});

test('webhooks: twenty copies confirm once', async () => {
  const d = await setup(5);
  const id = (await checkout(d, (await reserve(d)).body.reservation_id, 'k', 'pm_timeout')).body.id;
  const all = await Promise.all(Array.from({ length: 20 }, () => webhook({ id: `evt-${id}`, type: 'payment.succeeded', data: { order_id: id } })));
  assert.equal(all.filter((r) => r.body.result === 'applied').length, 1);
  await reaches(d, id, 'CONFIRMED');
  assert.equal((await audit(d)).inventory.sold, 1);
  assert.equal(sql('notifier', `SELECT count(*) FROM notifications WHERE order_id = '${id}'`), '1');
});

test('a transient payment failure is retried and then confirms', async () => {
  const d = await setup(5);
  const id = (await checkout(d, (await reserve(d)).body.reservation_id, 'k', 'pm_flaky')).body.id;
  assert.equal((await reaches(d, id, 'CONFIRMED', 20_000)).payment_attempt, 2);
  assert.equal(ledger(id).captured, 1);
});

test('compensation: a declined card cancels the order and returns the stock', async () => {
  const d = await setup(1);
  const id = (await checkout(d, (await reserve(d)).body.reservation_id, 'k', 'pm_decline')).body.id;
  assert.equal((await reserve(d)).status, 409, 'held while payment is pending');
  assert.equal((await reaches(d, id, 'CANCELLED')).reason, 'payment_failed');
  await until('stock to return', async () => (await audit(d)).inventory.available === 1);
  assert.equal(await until('the unit to sell again', async () => (await reserve(d)).status === 201 && 'yes'), 'yes');
});

test('compensation: payment that arrives after the timeout is refunded, never confirmed', async () => {
  const d = await setup(1);
  const id = (await checkout(d, (await reserve(d)).body.reservation_id, 'k', 'pm_timeout')).body.id;
  assert.equal((await reaches(d, id, 'CANCELLED', 60_000)).reason, 'payment_timeout');
  await until('stock to return', async () => (await audit(d)).inventory.available === 1);
  await webhook({ id: `late-${id}`, type: 'payment.succeeded', data: { order_id: id } });
  await reaches(d, id, 'REFUNDED');
  assert.equal(ledger(id).refunded, 1);
  assert.equal((await audit(d)).inventory.sold, 0);
});

const expireNow = (d: Drop) => sql('inventory', `UPDATE reservations SET expires_at = now() - interval '1 second' WHERE store_id = '${d.store_id}'`);
test('TTL: an abandoned reservation returns to stock and cannot be bought', async () => {
  const d = await setup(1);
  const rid = (await reserve(d)).body.reservation_id;
  expireNow(d);
  await until('expiry', async () => (await audit(d)).inventory.available === 1);
  assert.equal((await checkout(d, rid)).status, 410);
});

test('race: paid while the reservation is expiring ends confirmed or refunded, never both or neither', async () => {
  const d = await setup(20, 20);
  const orders = await Promise.all(d.users.map(async (_, i) => (await checkout(d, (await reserve(d, i)).body.reservation_id, 'k', 'pm_timeout', i)).body.id as string));
  await Promise.all([
    ...orders.map((id) => webhook({ id: `pay-${id}`, type: 'payment.succeeded', data: { order_id: id } })),
    (async () => expireNow(d))(),
  ]);
  const final = await Promise.all(orders.map((id, i) => until('a final state', async () => {
    const s = (await order(d, id, i)).body.status;
    return ['CONFIRMED', 'REFUNDED'].includes(s) && (s as string);
  }, 30_000)));
  const a = (await audit(d)).inventory;
  assert.equal(a.sold, final.filter((s) => s === 'CONFIRMED').length);
  assert.equal(a.available, final.filter((s) => s === 'REFUNDED').length);
  assert.equal(a.consistent, true);
});
