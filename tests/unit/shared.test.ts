import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import { test } from 'node:test';
import { signToken, verifyToken } from '../../src/shared/auth.ts';
import { signWebhook, verifyWebhook } from '../../src/shared/signature.ts';
import { assertEvent, eventTypes } from '../../src/shared/events.ts';
import { Breaker } from '../../src/shared/upstream.ts';
import { parsePaymentEvent } from '../../src/checkout/webhook.ts';
import { KeyedBatcher, QueueFull } from '../../src/shared/batcher.ts';
import { AdaptiveLimiter } from '../../src/gateway/limiter.ts';
import { sleep, uuidv7 } from '../../src/shared/context.ts';

test('webhook signature matches the documented formula and rejects tampering', () => {
  const raw = '{"a":1}';
  const now = 1_700_000_000;
  const byHand = `t=${now},v1=${createHmac('sha256', 's').update(`${now}.${raw}`).digest('hex')}`;
  assert.equal(signWebhook('s', raw, now), byHand);
  assert.equal(verifyWebhook('s', byHand, raw, 300, now), 'ok');
  assert.equal(verifyWebhook('s', byHand, '{"a":2}', 300, now), 'mismatch');
  assert.equal(verifyWebhook('other', byHand, raw, 300, now), 'mismatch');
  assert.equal(verifyWebhook('s', byHand, raw, 300, now + 301), 'stale');
  assert.equal(verifyWebhook('s', undefined, raw), 'missing');
  assert.equal(verifyWebhook('s', 'nonsense', raw), 'malformed');
});

test('tokens: round trip, expiry, wrong secret, and a swapped algorithm header', () => {
  const t = signToken('k', 'u1');
  assert.equal(verifyToken('k', t), 'u1');
  assert.equal(verifyToken('x', t), null);
  assert.equal(verifyToken('k', signToken('k', 'u1', -1)), null);
  const none = Buffer.from('{"alg":"none"}').toString('base64url');
  assert.equal(verifyToken('k', [none, t.split('.')[1], ''].join('.')), null);
});

test('events: every documented type compiles and bad data is refused', () => {
  assert.equal(eventTypes().length, 11);
  assert.throws(() => assertEvent({ type: 'OrderPaid' }), /violates its schema/);
  assert.throws(() => assertEvent({ type: 'Nope' }), /unknown event type/);
});

test('payment bodies: ours, flat, and unusable', () => {
  const order_id = '0190a000-0000-7000-8000-000000000001';
  assert.deepEqual(parsePaymentEvent({ id: 'e1', type: 'payment.succeeded', data: { order_id, payment_id: 'p' } }, 'h'), { eventId: 'e1', orderId: order_id, paymentId: 'p', outcome: 'succeeded', code: undefined, retriable: false });
  assert.equal(parsePaymentEvent({ order_id, status: 'success' }, 'h')?.eventId, 'body:h');
  assert.equal(parsePaymentEvent({ order_id, status: 'FAILED' }, 'h')?.outcome, 'failed');
  assert.equal(parsePaymentEvent({ order_id, status: 'unsuccessful' }, 'h')?.outcome, 'failed');
  assert.equal(parsePaymentEvent({ order_id, status: 'unpaid' }, 'h'), null);
  assert.equal(parsePaymentEvent({ status: 'success' }, 'h'), null);
  assert.equal(parsePaymentEvent({ order_id, type: 'payment.pending' }, 'h'), null);
});

test('breaker opens on failures, lets one probe through, and closes when it succeeds', () => {
  const b = new Breaker(4, 1000);
  for (let i = 0; i < 4; i++) b.record(false, 100_000);
  assert.equal(b.allow(100_500), false);
  assert.equal(b.allow(101_001), true);
  assert.equal(b.allow(101_002), false, 'only one probe at a time');
  b.record(true, 101_100);
  assert.equal(b.allow(101_101), true);
});

test('batcher: one transaction at a time per key, order kept, everyone gets their own answer', async () => {
  const sizes: number[] = [];
  let running = 0;
  const b = new KeyedBatcher<number, number>(async (_k, ops) => {
    assert.equal(++running, 1);
    await sleep(5);
    running--;
    sizes.push(ops.length);
    return ops.map((n) => (n === 7 ? new Error('seven') : n * 2));
  }, { maxBatch: 50 });
  const res = await Promise.allSettled(Array.from({ length: 120 }, (_, i) => b.submit('k', i)));
  assert.equal(res[7]!.status, 'rejected');
  assert.deepEqual(res.filter((r) => r.status === 'fulfilled').map((r) => r.value), Array.from({ length: 120 }, (_, i) => i * 2).filter((n) => n !== 14));
  assert.deepEqual(sizes, [50, 50, 20]);
  assert.equal(b.depth, 0);
});

test('batcher: a failed transaction rejects its batch only; a full queue sheds but never drops forced work', async () => {
  let fail = true;
  const b = new KeyedBatcher<number, number>(async (_k, ops) => {
    await sleep(5);
    if (fail) throw new Error('db');
    return ops;
  }, { maxQueue: 2 });
  await assert.rejects(b.submit('k', 1), /db/);
  fail = false;
  const a = [b.submit('k', 1), b.submit('k', 2)];
  await assert.rejects(b.submit('k', 3), QueueFull);
  assert.equal(await b.submit('k', 4, true), 4);
  assert.deepEqual(await Promise.all(a), [1, 2]);
});

test('uuidv7 is a valid, time-ordered id', () => {
  assert.match(uuidv7(), /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  assert.ok(uuidv7(1000) < uuidv7(2000));
});

test('adaptive limiter: backs off on a slow dependency, ignores blips, and recovers', () => {
  const l = new AdaptiveLimiter({ min: 10, max: 1000, targets: { checkout: 500 } });
  const tick = (ms: number, n = 20) => {
    for (let i = 0; i < n; i++) l.observe('checkout', ms);
    l.adjust();
  };
  tick(5000, 3);
  assert.equal(l.limit, 1000, 'three samples are not a trend');
  for (let i = 0; i < 20; i++) tick(900);
  assert.equal(l.limit, 10);
  for (let i = 0; i < 10; i++) assert.ok(l.tryAcquire());
  assert.equal(l.tryAcquire(), false);
  for (let i = 0; i < 60; i++) tick(50);
  assert.equal(l.limit, 1000);
});
