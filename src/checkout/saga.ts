import { createHash } from 'node:crypto';
import { KeyedBatcher, QueueFull } from '../shared/batcher.ts';
import { sleep, uuidv7, withCorrelation } from '../shared/context.ts';
import { pool, relaxedPool, tx, type Db } from '../shared/db.ts';
import { int } from '../shared/env.ts';
import { AppError, overloaded } from '../shared/errors.ts';
import { TOPICS, type EventEnvelope } from '../shared/events.ts';
import { log } from '../shared/log.ts';
import { counter, histogram } from '../shared/metrics.ts';
import { enqueue } from '../shared/outbox.ts';
import type { Upstream } from '../shared/upstream.ts';

export type Status = 'PENDING_PAYMENT' | 'PAID' | 'CONFIRMED' | 'CANCELLED' | 'REFUND_PENDING' | 'REFUNDED';
export interface Order {
  id: string;
  user_id: string;
  reservation_id: string;
  store_id: string;
  product_id: string;
  qty: number;
  amount_paise: number;
  payment_method: string;
  status: Status;
  reason: string | null;
  attempt: number;
  payment_id: string | null;
  deadline_at: Date;
  correlation_id: string;
  created_at: Date;
  updated_at: Date;
}

const PAYMENT_TIMEOUT_S = int('PAYMENT_TIMEOUT_SECONDS', 30);
const RECONCILE_AFTER_S = int('RECONCILE_AFTER_SECONDS', 8);
const MAX_ATTEMPTS = int('PAYMENT_MAX_ATTEMPTS', 3);
const LEASE_S = 15;

const transitions = counter('orders_total', 'Order state transitions', ['status', 'reason']);
const payments = counter('payment_results_total', 'Payment outcomes seen by checkout', ['outcome']);
const timeToConfirm = histogram('order_confirm_seconds', 'Checkout accepted to CONFIRMED', [], [0.25, 0.5, 1, 2, 3, 5, 10, 20, 30, 60]);

const EVENT_FOR: Partial<Record<Status, string>> = {
  PENDING_PAYMENT: 'OrderCreated', PAID: 'OrderPaid', CONFIRMED: 'OrderConfirmed', CANCELLED: 'OrderCancelled', REFUNDED: 'OrderRefunded',
};
const orderEvent = (type: string, o: Order) => ({
  topic: TOPICS.orders, type, key: o.id, correlationId: o.correlation_id,
  data: { order_id: o.id, reservation_id: o.reservation_id, user_id: o.user_id, store_id: o.store_id, product_id: o.product_id, qty: o.qty, amount_paise: o.amount_paise, attempt: o.attempt, reason: o.reason },
});

interface Move {
  id: string;
  from: Status;
  to: Status;
  reason?: string;
  paymentId?: string;
  nextInSeconds?: number;
}
/**
 * The only way orders change state: a compare-and-set on the current status, with the event in the
 * same transaction. A move that lost its race is missing from the result and has no side effects.
 * An order may appear once per call.
 */
async function transition(c: Db, moves: Move[]): Promise<Map<string, Order>> {
  if (!moves.length) return new Map();
  const { rows } = await c.query(
    `UPDATE orders o SET status = m.dst, reason = coalesce(m.reason, o.reason), payment_id = coalesce(m.pid, o.payment_id), updated_at = now(),
       next_action_at = now() + make_interval(secs => m.next)
     FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[], $6::float8[]) AS m(id, src, dst, reason, pid, next)
     WHERE o.id = m.id AND o.status = m.src RETURNING o.*`,
    [moves.map((m) => m.id), moves.map((m) => m.from), moves.map((m) => m.to), moves.map((m) => m.reason ?? null), moves.map((m) => m.paymentId ?? null), moves.map((m) => m.nextInSeconds ?? null)],
  );
  const orders = rows as Order[];
  await enqueue(c, orders.flatMap((o) => (EVENT_FOR[o.status] ? [orderEvent(EVENT_FOR[o.status]!, o)] : [])));
  for (const o of orders) {
    const bad = o.status === 'CANCELLED' || o.status === 'REFUND_PENDING';
    transitions.inc({ status: o.status, reason: bad ? (o.reason ?? '') : '' });
    if (o.status === 'CONFIRMED') timeToConfirm.observe((Date.now() - o.created_at.getTime()) / 1000);
    log[bad ? 'warn' : 'info']('order state changed', { order_id: o.id, status: o.status, reason: o.reason ?? undefined, code: bad ? `ORDER_${(o.reason ?? o.status).toUpperCase()}` : undefined, correlation_id: o.correlation_id });
  }
  return new Map(orders.map((o) => [o.id, o]));
}

const CONFIRM_RETRY_S = 30; // OrderPaid is sent again if inventory has not answered by then

export const view = (o: Order) => ({
  id: o.id, status: o.status, reason: o.reason, reservation_id: o.reservation_id, store_id: o.store_id, product_id: o.product_id,
  qty: o.qty, amount_paise: o.amount_paise, payment_attempt: o.attempt, created_at: o.created_at, updated_at: o.updated_at,
});

interface NewOrder {
  userId: string;
  key: string;
  hash: string;
  method: string;
  correlationId: string;
  r: { id: string; store_id: string; product_id: string; qty: number; price_paise: number };
}
type Created = { order: Order; replayed: boolean };
const keyReused = () => new AppError(422, 'IDEMPOTENCY_KEY_REUSED', 'this Idempotency-Key was used with a different request');

/**
 * Creates a batch of orders in one transaction. The key is claimed first and only its winner may create
 * an order, so a request answered with 422 never leaves an order behind. Rows are inserted in sorted
 * order so that concurrent batches wait for each other instead of deadlocking.
 */
async function createOrders(ops: NewOrder[]): Promise<(Created | Error)[]> {
  return tx(async (c) => {
    const items = ops.map((o) => ({ ...o, id: uuidv7() }));
    const tag = (o: { userId: string; key: string }) => `${o.userId}\n${o.key}`;
    const byKey = [...items].sort((a, b) => (tag(a) < tag(b) ? -1 : 1));
    const claimed = await c.query(
      `INSERT INTO idempotency_keys (user_id, key, request_hash, order_id) SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::uuid[]) ON CONFLICT DO NOTHING RETURNING order_id`,
      [byKey.map((o) => o.userId), byKey.map((o) => o.key), byKey.map((o) => o.hash), byKey.map((o) => o.id)],
    );
    const winners = new Set(claimed.rows.map((r) => r.order_id as string));

    const mine = items.filter((o) => winners.has(o.id)).sort((a, b) => (a.r.id < b.r.id ? -1 : 1));
    const inserted = await c.query(
      `INSERT INTO orders (id, user_id, reservation_id, store_id, product_id, qty, amount_paise, payment_method, correlation_id, status, deadline_at, next_action_at)
       SELECT *, 'PENDING_PAYMENT', now() + make_interval(secs => $10), now()
       FROM unnest($1::uuid[], $2::text[], $3::uuid[], $4::text[], $5::text[], $6::int[], $7::bigint[], $8::text[], $9::text[]) ON CONFLICT (reservation_id) DO NOTHING RETURNING *`,
      [mine.map((o) => o.id), mine.map((o) => o.userId), mine.map((o) => o.r.id), mine.map((o) => o.r.store_id), mine.map((o) => o.r.product_id), mine.map((o) => o.r.qty), mine.map((o) => o.r.qty * o.r.price_paise), mine.map((o) => o.method), mine.map((o) => o.correlationId), PAYMENT_TIMEOUT_S],
    );
    const fresh = inserted.rows as Order[];
    await enqueue(c, fresh.map((o) => orderEvent('OrderCreated', o)));

    const byReservation = new Map(fresh.map((o) => [o.reservation_id, o]));
    const isFresh = new Set(fresh.map((o) => o.id));
    if (isFresh.size < items.length) {
      const { rows } = await c.query('SELECT * FROM orders WHERE reservation_id = ANY($1::uuid[])', [items.map((o) => o.r.id)]);
      for (const o of rows) byReservation.set(o.reservation_id, o);
      // A new key for a reservation that already has an order points at that order.
      const adopt = mine.filter((o) => !isFresh.has(o.id));
      if (adopt.length)
        await c.query('UPDATE idempotency_keys k SET order_id = u.new FROM unnest($1::text[], $2::text[], $3::uuid[]) AS u(uid, key, new) WHERE k.user_id = u.uid AND k.key = u.key',
          [adopt.map((o) => o.userId), adopt.map((o) => o.key), adopt.map((o) => byReservation.get(o.r.id)!.id)]);
    }
    const lost = items.filter((o) => !winners.has(o.id));
    const hashes = new Map<string, string>();
    if (lost.length) {
      const { rows } = await c.query('SELECT k.user_id, k.key, k.request_hash FROM idempotency_keys k JOIN unnest($1::text[], $2::text[]) AS u(uid, key) ON k.user_id = u.uid AND k.key = u.key', [lost.map((o) => o.userId), lost.map((o) => o.key)]);
      for (const r of rows) hashes.set(`${r.user_id}\n${r.key}`, r.request_hash);
    }
    for (const o of fresh) {
      transitions.inc({ status: 'PENDING_PAYMENT', reason: '' });
      log.info('order created', { order_id: o.id, reservation_id: o.reservation_id, correlation_id: o.correlation_id });
    }
    return items.map((o) => {
      if (!winners.has(o.id) && hashes.get(tag(o)) !== o.hash) return keyReused();
      return { order: byReservation.get(o.r.id)!, replayed: !isFresh.has(o.id) };
    });
  });
}
const creations = new KeyedBatcher<NewOrder, Created>((_k, ops) => createOrders(ops), { maxBatch: 200, maxQueue: 5000 });

export async function checkout(inventory: Upstream, userId: string, key: string, body: { reservation_id: string; payment_method?: string }, correlationId: string): Promise<Created> {
  const method = body.payment_method ?? 'pm_default';
  const reservationId = body.reservation_id.toLowerCase();
  const hash = createHash('sha256').update(`${reservationId}\n${method}`).digest('hex');

  // Repeats are answered here, before touching inventory: by key first, then by reservation.
  const { rows } = await pool.query(
    `SELECT k.request_hash, o.* FROM idempotency_keys k JOIN orders o ON o.id = k.order_id WHERE k.user_id = $1 AND k.key = $2
     UNION ALL SELECT NULL, o.* FROM orders o WHERE o.reservation_id = $3 AND o.user_id = $1`,
    [userId, key, reservationId],
  );
  const byKey = rows.find((r) => r.request_hash);
  if (byKey && byKey.request_hash !== hash) throw keyReused();
  if (rows[0]) return { order: byKey ?? rows[0], replayed: true };

  // Step 1: pin the reservation. If we crash after this, its TTL frees the stock: nothing to clean up.
  const res = await inventory.request('POST', `/internal/reservations/${reservationId}/hold`, { headers: { 'x-user-id': userId }, body: {} });
  if (res.status !== 200) {
    const e = res.json().error;
    throw new AppError(res.status >= 500 ? 503 : res.status, e?.code ?? 'INVENTORY_ERROR', e?.message ?? 'inventory error', { retryAfter: res.status >= 500 || res.status === 429 ? 2 : undefined });
  }
  // Step 2: order, key and OrderCreated commit together. The saga worker takes it from there.
  try {
    return await creations.submit('create', { userId, key, hash, method, correlationId, r: res.json() });
  } catch (err) {
    if (err instanceof QueueFull) throw overloaded('OVERLOADED', 'too many checkouts right now');
    throw err;
  }
}

export interface PaymentNotice {
  eventId: string;
  orderId: string;
  paymentId?: string;
  outcome: 'succeeded' | 'failed';
  code?: string;
  retriable?: boolean;
}

type Applied = 'applied' | 'duplicate' | 'ignored' | 'unknown_order';

async function requestRefund(c: Db, orderId: string, paymentId: string): Promise<void> {
  await c.query('INSERT INTO refunds (payment_id, order_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [paymentId, orderId]);
}

/** Splits work so that each order appears at most once per round, keeping arrival order. */
function rounds<T>(items: T[], id: (t: T) => string): T[][] {
  const out: T[][] = [];
  const seen = new Map<string, number>();
  for (const t of items) {
    const n = seen.get(id(t)) ?? 0;
    seen.set(id(t), n + 1);
    (out[n] ??= []).push(t);
  }
  return out;
}

/** Applies payment results exactly once, whether they come from webhooks or from reconciliation. */
async function applyPayments(ns: PaymentNotice[]): Promise<Applied[]> {
  return tx(async (c) => {
    const results = new Map<PaymentNotice, Applied>();
    // Row locks first, in id order: webhook, reconciler and inventory answers for one order run one at a time.
    const { rows } = await c.query('SELECT * FROM orders WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE', [[...new Set(ns.map((n) => n.orderId))]]);
    const orders = new Map<string, Order>(rows.map((o) => [o.id, o]));

    // One payment reaching one outcome is one fact, whether a webhook, its duplicate, or the reconciler
    // reports it. Keying on the event id alone would let a late failure of attempt 1 hit attempt 2.
    const fact = (n: PaymentNotice) => (n.paymentId ? `${n.orderId}:${n.paymentId}:${n.outcome}` : n.eventId);
    const known = ns.filter((n) => orders.has(n.orderId));
    const { rows: added } = await c.query(
      'INSERT INTO webhook_events (event_id, order_id, type) SELECT * FROM unnest($1::text[], $2::uuid[], $3::text[]) ORDER BY 1 ON CONFLICT DO NOTHING RETURNING event_id',
      [known.map(fact), known.map((n) => n.orderId), known.map((n) => n.outcome)],
    );
    const unseen = new Set(added.map((r) => r.event_id as string));
    const todo = known.filter((n) => unseen.delete(fact(n)));
    for (const n of ns) results.set(n, orders.has(n.orderId) ? 'duplicate' : 'unknown_order');

    for (const round of rounds(todo, (n) => n.orderId)) {
      const moves: Move[] = [];
      for (const n of round) {
        const o = orders.get(n.orderId)!;
        const pid = n.paymentId ?? o.payment_id ?? undefined;
        results.set(n, 'applied');
        if (n.outcome === 'succeeded') {
          if (o.status === 'PENDING_PAYMENT') {
            payments.inc({ outcome: 'succeeded' });
            moves.push({ id: o.id, from: 'PENDING_PAYMENT', to: 'PAID', paymentId: pid, nextInSeconds: CONFIRM_RETRY_S });
          } else if (o.status === 'CANCELLED') {
            // The money arrived after we gave up and released the stock. Never resurrect; refund.
            payments.inc({ outcome: 'late_success' });
            if (pid) await requestRefund(c, o.id, pid);
            moves.push({ id: o.id, from: 'CANCELLED', to: 'REFUND_PENDING', reason: 'late_payment', paymentId: pid });
          } else if (pid && o.payment_id && pid !== o.payment_id) {
            payments.inc({ outcome: 'double_charge' });
            log.error('second capture for one order, refunding it', { order_id: o.id, code: 'DOUBLE_CHARGE', payment_id: pid, correlation_id: o.correlation_id });
            await requestRefund(c, o.id, pid);
          } else results.set(n, 'ignored');
        } else if (o.status !== 'PENDING_PAYMENT' || (n.paymentId && o.payment_id && n.paymentId !== o.payment_id)) {
          results.set(n, 'ignored'); // a failure of an older attempt must not kill the current one
        } else if (n.retriable && o.attempt < MAX_ATTEMPTS && o.deadline_at.getTime() > Date.now()) {
          payments.inc({ outcome: 'retry' });
          await c.query('UPDATE orders SET attempt = attempt + 1, payment_id = NULL, updated_at = now(), next_action_at = now() + make_interval(secs => $2) WHERE id = $1', [o.id, 0.25 * 2 ** o.attempt]);
          log.warn('payment attempt failed, retrying', { order_id: o.id, attempt: o.attempt, code: 'PAYMENT_RETRY', detail: n.code, correlation_id: o.correlation_id });
          orders.set(o.id, { ...o, attempt: o.attempt + 1, payment_id: null });
        } else {
          payments.inc({ outcome: 'failed' });
          moves.push({ id: o.id, from: 'PENDING_PAYMENT', to: 'CANCELLED', reason: 'payment_failed' });
        }
      }
      for (const [id, o] of await transition(c, moves)) orders.set(id, o);
    }
    return ns.map((n) => results.get(n)!);
  });
}
const paymentBatch = new KeyedBatcher<PaymentNotice, Applied>((_k, ns) => applyPayments(ns), { maxBatch: 200 });
export const applyPayment = (n: PaymentNotice): Promise<Applied> => paymentBatch.submit('payment', { ...n, orderId: n.orderId.toLowerCase() }, true);

/** Inventory's answers. Each is a guarded transition, so redelivery changes nothing. */
export async function onInventoryEvents(events: EventEnvelope[]): Promise<void> {
  await tx(async (c) => {
    // Everything is keyed and locked by order id, the same order applyPayments uses.
    const { rows } = await c.query('SELECT id, reservation_id FROM orders WHERE reservation_id = ANY($1::uuid[]) ORDER BY id FOR UPDATE', [events.map((e) => e.data.reservation_id)]);
    const orderOf = new Map<string, string>(rows.map((r) => [r.reservation_id, r.id]));
    const mine = events.flatMap((e) => (orderOf.has(e.data.reservation_id) ? [{ e, id: orderOf.get(e.data.reservation_id)! }] : []));
    for (const round of rounds(mine, (x) => x.id)) {
      const moved = await transition(c, round.map(({ e, id }): Move =>
        e.type === 'ReservationConfirmed' ? { id, from: 'PAID', to: 'CONFIRMED' }
          : e.type === 'ReservationConfirmRejected' ? { id, from: 'PAID', to: 'REFUND_PENDING', reason: 'reservation_lost' }
            : { id, from: 'PENDING_PAYMENT', to: 'CANCELLED', reason: 'reservation_expired' }));
      for (const o of moved.values()) if (o.status === 'REFUND_PENDING' && o.payment_id) await requestRefund(c, o.id, o.payment_id);
    }
  });
}

interface ProviderPayment {
  id: string;
  status: 'pending' | 'succeeded' | 'failed';
  code?: string;
  retriable?: boolean;
}
const chargeKey = (o: Order) => `${o.id}:${o.attempt}`;

async function step(provider: Upstream, o: Order): Promise<void> {
  if (o.status === 'PAID') {
    log.warn('inventory has not confirmed yet, asking again', { order_id: o.id, code: 'CONFIRM_SLOW' });
    await tx(async (c) => {
      const still = await c.query(`UPDATE orders SET next_action_at = now() + interval '30 seconds' WHERE id = $1 AND status = 'PAID' RETURNING id`, [o.id]);
      if (still.rowCount) await enqueue(c, [orderEvent('OrderPaid', o)]);
    });
    return;
  }
  const expired = o.deadline_at.getTime() <= Date.now();
  let p: ProviderPayment | undefined;
  try {
    // Same key every time, so a crash between charge and commit cannot charge twice.
    const res = o.payment_id || expired
      ? await provider.request('GET', `/internal/payments/${encodeURIComponent(chargeKey(o))}`)
      : await provider.request('POST', '/internal/payments', {
          headers: { 'idempotency-key': chargeKey(o) },
          body: { order_id: o.id, amount_paise: o.amount_paise, method: o.payment_method, attempt: o.attempt },
        });
    if (res.status < 300) p = res.json<ProviderPayment>();
    else if (res.status !== 404) throw new AppError(503, 'PROVIDER_ERROR', `provider answered ${res.status}`);
  } catch (err) {
    payments.inc({ outcome: 'provider_error' });
    log.warn('payment provider call failed', { err, code: 'PAYMENT_PROVIDER_ERROR', order_id: o.id });
    // Past the deadline we still cancel: if the charge did go through, its webhook triggers a refund.
    if (!expired) {
      await relaxedPool.query('UPDATE orders SET next_action_at = now() + make_interval(secs => $2) WHERE id = $1 AND status = $3', [o.id, 1 + Math.random(), 'PENDING_PAYMENT']);
      return;
    }
  }
  if (p && p.status !== 'pending') {
    // The webhook was lost or slow; applyPayment dedupes if it still turns up.
    await applyPayment({ eventId: `reconcile:${p.id}:${p.status}`, orderId: o.id, paymentId: p.id, outcome: p.status, code: p.code, retriable: p.retriable });
    return;
  }
  if (expired) {
    payments.inc({ outcome: 'timeout' });
    await tx((c) => transition(c, [{ id: o.id, from: 'PENDING_PAYMENT', to: 'CANCELLED', reason: 'payment_timeout' }]));
    return;
  }
  await charged.submit('charged', { id: o.id, attempt: o.attempt, paymentId: p?.id }, true);
}

/** Records charges that are now waiting for a webhook. Relaxed: if lost, the step reruns with the same charge key. */
const charged = new KeyedBatcher<{ id: string; attempt: number; paymentId?: string }, null>(async (_k, ops) => {
  await relaxedPool.query(
    `UPDATE orders o SET payment_id = coalesce(u.pid, o.payment_id), next_action_at = least(now() + make_interval(secs => $4), greatest(o.deadline_at, now() + interval '100 ms'))
     FROM (SELECT o2.id, t.pid, t.attempt FROM unnest($1::uuid[], $2::int[], $3::text[]) AS t(id, attempt, pid) JOIN orders o2 ON o2.id = t.id ORDER BY o2.id FOR UPDATE OF o2) u
     WHERE o.id = u.id AND o.status = 'PENDING_PAYMENT' AND o.attempt = u.attempt`,
    [ops.map((o) => o.id), ops.map((o) => o.attempt), ops.map((o) => o.paymentId ?? null), RECONCILE_AFTER_S],
  );
  return ops.map(() => null);
}, { maxBatch: 200 });

async function refundStep(provider: Upstream, r: { payment_id: string; order_id: string; attempts: number }): Promise<void> {
  const res = await provider.request('POST', '/internal/refunds', { headers: { 'idempotency-key': `refund:${r.payment_id}` }, body: { payment_id: r.payment_id } });
  if (res.status >= 500 || res.status === 429) throw new AppError(503, 'PROVIDER_ERROR', `provider answered ${res.status}`);
  const ok = res.status < 300;
  await tx(async (c) => {
    await c.query('UPDATE refunds SET status = $2, next_action_at = NULL WHERE payment_id = $1', [r.payment_id, ok ? 'DONE' : 'FAILED']);
    if (ok) await transition(c, [{ id: r.order_id, from: 'REFUND_PENDING', to: 'REFUNDED' }]);
    else log.error('refund rejected, needs a human', { order_id: r.order_id, code: 'REFUND_REJECTED', status: res.status });
  });
}

/**
 * Drives every saga timer from the database, so any replica can pick up after a crash.
 * Claiming takes a short lease instead of holding a row lock across the provider call.
 */
export function startSagaWorker(provider: Upstream): () => void {
  let running = true;
  const loop = async (name: string, claim: () => Promise<any[]>, act: (row: any) => Promise<void>) => {
    while (running) {
      try {
        const rows = await claim();
        await Promise.all(
          rows.map((row) =>
            withCorrelation(row.correlation_id ?? 'refund', () => act(row)).catch((err) => log.warn(`${name} step failed, lease will expire`, { err, order_id: row.order_id ?? row.id })),
          ),
        );
        if (rows.length < 50) await sleep(rows.length ? 25 : 100);
      } catch (err) {
        log.error(`${name} loop failed`, { err, code: 'SAGA_LOOP_FAILED' });
        await sleep(1000);
      }
    }
  };
  const due = (table: string, pk: string) => async () =>
    (
      await relaxedPool.query(
        `UPDATE ${table} SET next_action_at = now() + interval '${LEASE_S} seconds' WHERE ${pk} IN (
           SELECT ${pk} FROM ${table} WHERE next_action_at <= now() ORDER BY next_action_at LIMIT 200 FOR UPDATE SKIP LOCKED) RETURNING *`,
      )
    ).rows;
  void loop('saga', due('orders', 'id'), (o) => step(provider, o));
  void loop('refund', due('refunds', 'payment_id'), (r) => refundStep(provider, r));
  return () => {
    running = false;
  };
}
