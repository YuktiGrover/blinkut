import { createHash } from 'node:crypto';
import { sleep, uuidv7, withCorrelation } from '../shared/context.ts';
import { pool, tx, type Db } from '../shared/db.ts';
import { int } from '../shared/env.ts';
import { AppError } from '../shared/errors.ts';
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

/**
 * The only way an order changes state: a compare-and-set on the current status, with its event in
 * the same transaction. A lost race returns null and has no side effects.
 */
async function transition(c: Db, id: string, from: Status[], to: Status, o: { reason?: string; paymentId?: string; nextInSeconds?: number } = {}): Promise<Order | null> {
  const { rows } = await c.query(
    `UPDATE orders SET status = $3, reason = coalesce($4, reason), payment_id = coalesce($5, payment_id), updated_at = now(),
       next_action_at = CASE WHEN $6::float8 IS NULL THEN NULL ELSE now() + make_interval(secs => $6::float8) END
     WHERE id = $1 AND status = ANY($2) RETURNING *`,
    [id, from, to, o.reason ?? null, o.paymentId ?? null, o.nextInSeconds ?? null],
  );
  const order = rows[0] as Order | undefined;
  if (!order) return null;
  const type = EVENT_FOR[to];
  if (type) await enqueue(c, [orderEvent(type, order)]);
  transitions.inc({ status: to, reason: o.reason ?? '' });
  if (to === 'CONFIRMED') timeToConfirm.observe((Date.now() - order.created_at.getTime()) / 1000);
  log[to === 'CANCELLED' || to === 'REFUND_PENDING' ? 'warn' : 'info']('order state changed', { order_id: id, status: to, reason: o.reason, code: to === 'CANCELLED' || to === 'REFUND_PENDING' ? `ORDER_${(o.reason ?? to).toUpperCase()}` : undefined, correlation_id: order.correlation_id });
  return order;
}

const paidStep = { nextInSeconds: 30 }; // re-sends OrderPaid if inventory has not answered by then

export const view = (o: Order) => ({
  id: o.id, status: o.status, reason: o.reason, reservation_id: o.reservation_id, store_id: o.store_id, product_id: o.product_id,
  qty: o.qty, amount_paise: o.amount_paise, payment_attempt: o.attempt, created_at: o.created_at, updated_at: o.updated_at,
});

export async function checkout(inventory: Upstream, userId: string, key: string, body: { reservation_id: string; payment_method?: string }, correlationId: string): Promise<{ order: Order; replayed: boolean }> {
  const method = body.payment_method ?? 'pm_default';
  const hash = createHash('sha256').update(`${body.reservation_id}\n${method}`).digest('hex');

  const prior = (await pool.query('SELECT k.request_hash, o.* FROM idempotency_keys k JOIN orders o ON o.id = k.order_id WHERE k.user_id = $1 AND k.key = $2', [userId, key])).rows[0];
  if (prior) {
    if (prior.request_hash !== hash) throw new AppError(422, 'IDEMPOTENCY_KEY_REUSED', 'this Idempotency-Key was used with a different request');
    return { order: prior, replayed: true };
  }
  const existing = (await pool.query('SELECT * FROM orders WHERE reservation_id = $1 AND user_id = $2', [body.reservation_id, userId])).rows[0];
  if (existing) return { order: existing, replayed: true };

  // Step 1: pin the reservation. If we crash after this, its TTL frees the stock: nothing to clean up.
  const res = await inventory.request('POST', `/internal/reservations/${body.reservation_id}/hold`, { headers: { 'x-user-id': userId }, body: {} });
  if (res.status !== 200) {
    const e = res.json().error;
    throw new AppError(res.status >= 500 ? 503 : res.status, e?.code ?? 'INVENTORY_ERROR', e?.message ?? 'inventory error', { retryAfter: res.status >= 500 ? 2 : undefined });
  }
  const r = res.json();

  // Step 2: order, key and OrderCreated commit together. The UNIQUE constraints settle concurrent retries.
  return tx(async (c) => {
    const { rows } = await c.query(
      `INSERT INTO orders (id, user_id, reservation_id, store_id, product_id, qty, amount_paise, payment_method, status, deadline_at, next_action_at, correlation_id)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'PENDING_PAYMENT', now() + make_interval(secs => $9), now(), $10)
       ON CONFLICT (reservation_id) DO NOTHING RETURNING *`,
      [uuidv7(), userId, r.id, r.store_id, r.product_id, r.qty, r.qty * r.price_paise, method, PAYMENT_TIMEOUT_S, correlationId],
    );
    const order: Order = rows[0] ?? (await c.query('SELECT * FROM orders WHERE reservation_id = $1', [r.id])).rows[0];
    const k = await c.query('INSERT INTO idempotency_keys VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING', [userId, key, hash, order.id]);
    if (!k.rowCount) {
      const won = (await c.query('SELECT order_id FROM idempotency_keys WHERE user_id = $1 AND key = $2', [userId, key])).rows[0];
      if (won.order_id !== order.id) throw new AppError(422, 'IDEMPOTENCY_KEY_REUSED', 'this Idempotency-Key was used with a different request');
    }
    if (rows[0]) {
      await enqueue(c, [orderEvent('OrderCreated', order)]);
      transitions.inc({ status: 'PENDING_PAYMENT', reason: '' });
      log.info('order created', { order_id: order.id, reservation_id: r.id });
    }
    return { order, replayed: !rows[0] };
  });
}

export interface PaymentNotice {
  eventId: string;
  orderId: string;
  paymentId?: string;
  outcome: 'succeeded' | 'failed';
  code?: string;
  retriable?: boolean;
}

async function requestRefund(c: Db, orderId: string, paymentId: string): Promise<void> {
  await c.query('INSERT INTO refunds (payment_id, order_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [paymentId, orderId]);
}

/** Applies a payment result exactly once, from a webhook or from reconciliation. */
export async function applyPayment(n: PaymentNotice): Promise<'applied' | 'duplicate' | 'ignored' | 'unknown_order'> {
  return tx(async (c) => {
    // Row lock first: webhook, reconciler and inventory answers for one order run one at a time.
    const o = (await c.query('SELECT * FROM orders WHERE id = $1 FOR UPDATE', [n.orderId])).rows[0] as Order | undefined;
    if (!o) return 'unknown_order';
    // One payment reaching one outcome is one fact, whether a webhook, its duplicate, or the reconciler
    // reports it. Keying on the event id alone would let a late failure of attempt 1 hit attempt 2.
    const fact = n.paymentId ? `${n.orderId}:${n.paymentId}:${n.outcome}` : n.eventId;
    const first = await c.query('INSERT INTO webhook_events (event_id, order_id, type) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING', [fact, n.orderId, n.outcome]);
    if (!first.rowCount) return 'duplicate';
    const pid = n.paymentId ?? o.payment_id ?? undefined;

    if (n.outcome === 'succeeded') {
      if (o.status === 'PENDING_PAYMENT') {
        payments.inc({ outcome: 'succeeded' });
        await transition(c, o.id, ['PENDING_PAYMENT'], 'PAID', { paymentId: pid, ...paidStep });
        return 'applied';
      }
      if (o.status === 'CANCELLED') {
        // The money arrived after we gave up and released the stock. Never resurrect; refund.
        payments.inc({ outcome: 'late_success' });
        if (pid) await requestRefund(c, o.id, pid);
        await transition(c, o.id, ['CANCELLED'], 'REFUND_PENDING', { reason: 'late_payment', paymentId: pid });
        return 'applied';
      }
      if (pid && o.payment_id && pid !== o.payment_id) {
        payments.inc({ outcome: 'double_charge' });
        log.error('second capture for one order, refunding it', { order_id: o.id, code: 'DOUBLE_CHARGE', payment_id: pid });
        await requestRefund(c, o.id, pid);
        return 'applied';
      }
      return 'ignored';
    }

    // A failure of an older attempt must not kill the current one.
    if (o.status !== 'PENDING_PAYMENT' || (n.paymentId && o.payment_id && n.paymentId !== o.payment_id)) return 'ignored';
    if (n.retriable && o.attempt < MAX_ATTEMPTS && o.deadline_at.getTime() > Date.now()) {
      payments.inc({ outcome: 'retry' });
      await c.query('UPDATE orders SET attempt = attempt + 1, payment_id = NULL, updated_at = now(), next_action_at = now() + make_interval(secs => $2) WHERE id = $1', [o.id, 0.25 * 2 ** o.attempt]);
      log.warn('payment attempt failed, retrying', { order_id: o.id, attempt: o.attempt, code: 'PAYMENT_RETRY', detail: n.code });
      return 'applied';
    }
    payments.inc({ outcome: 'failed' });
    await transition(c, o.id, ['PENDING_PAYMENT'], 'CANCELLED', { reason: 'payment_failed' });
    return 'applied';
  });
}

/** Inventory's answers. Each is a guarded transition, so redelivery changes nothing. */
export async function onInventoryEvents(events: EventEnvelope[]): Promise<void> {
  await tx(async (c) => {
    // Lock in a fixed order so two consumers cannot deadlock on overlapping batches.
    for (const e of [...events].sort((a, b) => (a.data.reservation_id < b.data.reservation_id ? -1 : 1))) {
      if (e.type === 'ReservationConfirmed') await transition(c, e.data.order_id, ['PAID'], 'CONFIRMED');
      else if (e.type === 'ReservationConfirmRejected') {
        const o = await transition(c, e.data.order_id, ['PAID'], 'REFUND_PENDING', { reason: 'reservation_lost' });
        if (o?.payment_id) await requestRefund(c, o.id, o.payment_id);
      } else if (e.type === 'ReservationExpired' || e.type === 'ReservationReleased') {
        const o = (await c.query('SELECT id FROM orders WHERE reservation_id = $1', [e.data.reservation_id])).rows[0];
        if (o) await transition(c, o.id, ['PENDING_PAYMENT'], 'CANCELLED', { reason: 'reservation_expired' });
      }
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
      await pool.query('UPDATE orders SET next_action_at = now() + make_interval(secs => $2) WHERE id = $1 AND status = $3', [o.id, 1 + Math.random(), 'PENDING_PAYMENT']);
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
    await tx((c) => transition(c, o.id, ['PENDING_PAYMENT'], 'CANCELLED', { reason: 'payment_timeout' }));
    return;
  }
  await pool.query(
    `UPDATE orders SET payment_id = coalesce($2, payment_id), next_action_at = least(now() + make_interval(secs => $3), greatest(deadline_at, now() + interval '100 ms'))
     WHERE id = $1 AND status = 'PENDING_PAYMENT' AND attempt = $4`,
    [o.id, p?.id ?? null, RECONCILE_AFTER_S, o.attempt],
  );
}

async function refundStep(provider: Upstream, r: { payment_id: string; order_id: string; attempts: number }): Promise<void> {
  const res = await provider.request('POST', '/internal/refunds', { headers: { 'idempotency-key': `refund:${r.payment_id}` }, body: { payment_id: r.payment_id } });
  if (res.status >= 500 || res.status === 429) throw new AppError(503, 'PROVIDER_ERROR', `provider answered ${res.status}`);
  const ok = res.status < 300;
  await tx(async (c) => {
    await c.query('UPDATE refunds SET status = $2, next_action_at = NULL WHERE payment_id = $1', [r.payment_id, ok ? 'DONE' : 'FAILED']);
    if (ok) await transition(c, r.order_id, ['REFUND_PENDING'], 'REFUNDED');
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
      await pool.query(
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
