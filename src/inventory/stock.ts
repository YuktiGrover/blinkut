import { uuidv7 } from '../shared/context.ts';
import { relaxedPool, tx, type Db } from '../shared/db.ts';
import { AppError } from '../shared/errors.ts';
import { TOPICS } from '../shared/events.ts';
import { enqueue, type NewEvent } from '../shared/outbox.ts';

export type Op =
  | { kind: 'reserve'; userId: string; qty: number; idemKey?: string; anyStore?: boolean; correlationId?: string }
  | { kind: 'confirm' | 'release' | 'expire'; reservationId: string; orderId?: string; reason: string; correlationId?: string };

export interface Reservation {
  id: string;
  store_id: string;
  product_id: string;
  epoch: number;
  user_id: string;
  qty: number;
  price_paise: number;
  status: 'ACTIVE' | 'HELD' | 'CONFIRMED' | 'RELEASED' | 'EXPIRED';
  expires_at: Date;
  order_id: string | null;
  correlation_id: string | null;
  created_at?: Date;
}
export type Result = { reservation?: Reservation; outcome: string };

export const stockKey = (store: string, product: string) => `${store}:${product}`;
const SNAPSHOT = `SELECT s.*, p.name AS product_name, p.price_paise, st.name AS store_name, st.lat, st.lng
  FROM stock s JOIN products p USING (product_id) JOIN stores st USING (store_id)`;

export const stockEvent = (s: any): NewEvent => ({
  topic: TOPICS.stock,
  type: 'StockChanged',
  key: stockKey(s.store_id, s.product_id),
  data: {
    store_id: s.store_id, product_id: s.product_id, version: s.version, epoch: s.epoch,
    total: s.total, available: s.available, reserved: s.reserved, sold: s.sold,
    product_name: s.product_name, price_paise: s.price_paise, store_name: s.store_name, lat: s.lat, lng: s.lng,
  },
});

/**
 * Applies a batch of operations on one store and product in one transaction.
 * The stock row lock serialises every change to the counters, across all replicas.
 */
export async function applyBatch(store: string, product: string, ops: Op[], ttlSeconds: number): Promise<(Result | Error)[]> {
  return tx(async (c) => {
    const s = (await c.query(`${SNAPSHOT} WHERE s.store_id = $1 AND s.product_id = $2 FOR UPDATE OF s`, [store, product])).rows[0];
    if (!s) return ops.map(() => new AppError(404, 'UNKNOWN_PRODUCT', 'this store does not stock that product'));

    const out: (Result | Error)[] = new Array(ops.length);
    const events: NewEvent[] = [];
    const key = stockKey(store, product);
    let { available, reserved, sold } = s as { available: number; reserved: number; sold: number };

    // 1. Settlements first, so units they free can serve the reserves in the same batch.
    const ids = [...new Set(ops.flatMap((o) => (o.kind === 'reserve' ? [] : [o.reservationId])))];
    if (ids.length) {
      const { rows } = await c.query('SELECT *, expires_at <= now() AS due FROM reservations WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE', [ids]);
      const byId = new Map<string, Reservation & { due: boolean }>(rows.map((r) => [r.id, r]));
      const changed: Reservation[] = [];
      ops.forEach((o, i) => {
        if (o.kind === 'reserve') return;
        const r = byId.get(o.reservationId);
        const base = r && { store_id: store, product_id: product, reservation_id: r.id, user_id: r.user_id, qty: r.qty };
        const cid = o.correlationId ?? r?.correlation_id;
        const open = r?.status === 'ACTIVE' || r?.status === 'HELD';
        if (o.kind === 'confirm') {
          // State decides, not the clock: until the sweeper has expired it, the unit is still ours.
          if (r && (open || (r.status === 'CONFIRMED' && r.order_id === o.orderId))) {
            if (open) {
              r.status = 'CONFIRMED';
              r.order_id = o.orderId ?? null;
              reserved -= r.qty;
              sold += r.qty;
              changed.push(r);
            }
            // Repeated for a duplicate command: the asker may have missed the first answer.
            events.push({ topic: TOPICS.reservations, type: 'ReservationConfirmed', key, correlationId: cid, data: { ...base, order_id: o.orderId } });
            out[i] = { reservation: r, outcome: 'confirmed' };
          } else {
            events.push({ topic: TOPICS.reservations, type: 'ReservationConfirmRejected', key, correlationId: cid, data: { store_id: store, product_id: product, reservation_id: o.reservationId, order_id: o.orderId, reason: r?.status ?? 'NOT_FOUND' } });
            out[i] = { reservation: r, outcome: 'rejected' };
          }
          return;
        }
        if (!r || !open || (o.kind === 'expire' && !r.due)) {
          out[i] = { reservation: r, outcome: 'noop' };
          return;
        }
        r.status = o.kind === 'expire' ? 'EXPIRED' : 'RELEASED';
        reserved -= r.qty;
        available += r.qty;
        changed.push(r);
        events.push({ topic: TOPICS.reservations, type: o.kind === 'expire' ? 'ReservationExpired' : 'ReservationReleased', key, correlationId: cid, data: { ...base, reason: o.reason } });
        out[i] = { reservation: r, outcome: r.status.toLowerCase() };
      });
      if (changed.length)
        await c.query(
          `UPDATE reservations r SET status = u.status, order_id = coalesce(u.order_id, r.order_id), updated_at = now()
           FROM unnest($1::uuid[], $2::text[], $3::uuid[]) AS u(id, status, order_id) WHERE r.id = u.id`,
          [changed.map((r) => r.id), changed.map((r) => r.status), changed.map((r) => r.order_id)],
        );
    }

    // 2. Reserves, first come first served, against what is left.
    const keys = ops.flatMap((o) => (o.kind === 'reserve' && o.idemKey ? [o] : []));
    const seen = new Map<string, Reservation>();
    if (keys.length) {
      const { rows } = await c.query(
        'SELECT r.* FROM reservations r JOIN unnest($1::text[], $2::text[]) AS k(u, i) ON r.user_id = k.u AND r.idem_key = k.i',
        [keys.map((o) => o.userId), keys.map((o) => o.idemKey)],
      );
      for (const r of rows) seen.set(`${r.user_id}\n${r.idem_key}`, r);
    }
    const fresh: Array<{ i: number; op: Op & { kind: 'reserve' }; id: string }> = [];
    const repeats: Array<{ i: number; of: string }> = [];
    ops.forEach((o, i) => {
      if (o.kind !== 'reserve') return;
      const k = o.idemKey && `${o.userId}\n${o.idemKey}`;
      const prior = k ? seen.get(k) : undefined;
      if (prior) {
        const same = (prior.store_id === store || o.anyStore) && prior.product_id === product && prior.qty === o.qty;
        if (!same) out[i] = new AppError(422, 'IDEMPOTENCY_KEY_REUSED', 'this key was used for a different reservation');
        else if (prior.created_at) out[i] = { reservation: prior, outcome: 'replayed' };
        else repeats.push({ i, of: prior.id });
        return;
      }
      if (available < o.qty) {
        out[i] = new AppError(409, 'SOLD_OUT', available === 0 ? 'sold out' : `only ${available} left`, { extra: { available } });
        return;
      }
      available -= o.qty;
      reserved += o.qty;
      const id = uuidv7();
      fresh.push({ i, op: o, id });
      if (k) seen.set(k, { id, store_id: store, product_id: product, qty: o.qty } as Reservation);
    });
    if (fresh.length) {
      const { rows } = await c.query(
        `INSERT INTO reservations (id, store_id, product_id, epoch, user_id, qty, price_paise, status, expires_at, idem_key, correlation_id)
         SELECT id, $1, $2, $3, u, q, $4, 'ACTIVE', now() + make_interval(secs => $5), k, cid
         FROM unnest($6::uuid[], $7::text[], $8::int[], $9::text[], $10::text[]) AS t(id, u, q, k, cid)
         ON CONFLICT DO NOTHING RETURNING *`,
        [store, product, s.epoch, s.price_paise, ttlSeconds, fresh.map((f) => f.id), fresh.map((f) => f.op.userId), fresh.map((f) => f.op.qty), fresh.map((f) => f.op.idemKey ?? null), fresh.map((f) => f.op.correlationId ?? null)],
      );
      const inserted = new Map<string, Reservation>(rows.map((r) => [r.id, r]));
      for (const f of fresh) {
        const r = inserted.get(f.id);
        if (!r) {
          // The same key won concurrently on another product; give the units back.
          available += f.op.qty;
          reserved -= f.op.qty;
          out[f.i] = new AppError(422, 'IDEMPOTENCY_KEY_REUSED', 'this key was used for a different reservation');
          continue;
        }
        out[f.i] = { reservation: r, outcome: 'reserved' };
        events.push({ topic: TOPICS.reservations, type: 'ReservationCreated', key, correlationId: f.op.correlationId, data: { store_id: store, product_id: product, reservation_id: r.id, user_id: r.user_id, qty: r.qty, expires_at: r.expires_at.toISOString() } });
      }
      for (const { i, of } of repeats) {
        const r = inserted.get(of);
        out[i] = r ? { reservation: r, outcome: 'replayed' } : new AppError(422, 'IDEMPOTENCY_KEY_REUSED', 'this key was used for a different reservation');
      }
    }

    // 3. One counter update and one snapshot event for the whole batch.
    if (available !== s.available || reserved !== s.reserved || sold !== s.sold) {
      const version = s.version + 1;
      await c.query('UPDATE stock SET available = $3, reserved = $4, sold = $5, version = $6, updated_at = now() WHERE store_id = $1 AND product_id = $2', [store, product, available, reserved, sold, version]);
      events.push(stockEvent({ ...s, available, reserved, sold, version }));
    }
    await enqueue(c, events);
    return out;
  });
}

export interface HoldOp {
  id: string;
  userId: string;
}
/**
 * Extends open reservations while payment is pending. The status and expiry checks run under the row
 * lock, so a hold cannot revive an expired reservation. Commits are relaxed: losing a hold in a crash
 * leaves the shorter original TTL, and the worst outcome is a refund, never an oversell.
 */
export async function holdBatch(ops: HoldOp[], holdSeconds: number): Promise<(Reservation | Error)[]> {
  return tx(async (c) => {
    const ids = [...new Set(ops.map((o) => o.id))];
    // Locked in id order, like settlements, so the two cannot deadlock.
    const { rows } = await c.query(`SELECT *, status IN ('ACTIVE','HELD') AND expires_at > now() AS usable FROM reservations WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE`, [ids]);
    const byId = new Map<string, Reservation & { usable: boolean }>(rows.map((r) => [r.id, r]));
    const out = ops.map((o) => {
      const r = byId.get(o.id);
      if (!r || r.user_id !== o.userId) return new AppError(404, 'RESERVATION_NOT_FOUND', 'no such reservation');
      if (r.usable) return r;
      if (r.status === 'CONFIRMED') return new AppError(409, 'RESERVATION_USED', 'this reservation is already part of an order');
      return new AppError(410, 'RESERVATION_EXPIRED', 'the reservation has expired or was released');
    });
    const good = [...new Set(out.flatMap((r) => (r instanceof Error ? [] : [r.id])))];
    if (good.length) await c.query(`UPDATE reservations SET status = 'HELD', expires_at = greatest(expires_at, now() + make_interval(secs => $2)), updated_at = now() WHERE id = ANY($1::uuid[])`, [good, holdSeconds]);
    return out;
  }, relaxedPool);
}

/** Sets stock to a known value and voids open reservations. Used by the eval hook and restocking demos. */
export async function resetStock(store: string, product: string, stock: number, price = 9900): Promise<void> {
  await tx(async (c) => {
    let h = 0;
    for (const ch of store) h = (h * 31 + ch.charCodeAt(0)) % 10_000;
    await c.query('INSERT INTO stores VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING', [store, `Store ${store}`, 12.85 + (h % 100) / 500, 77.5 + Math.floor(h / 100) / 500]);
    await c.query('INSERT INTO products VALUES ($1, $2, $3) ON CONFLICT DO NOTHING', [product, `Product ${product}`, price]);
    await c.query('INSERT INTO stock (store_id, product_id, epoch, total, available) VALUES ($1, $2, 0, 0, 0) ON CONFLICT DO NOTHING', [store, product]);
    await c.query('SELECT 1 FROM stock WHERE store_id = $1 AND product_id = $2 FOR UPDATE', [store, product]);
    const voided = await c.query(
      `UPDATE reservations SET status = 'RELEASED', updated_at = now()
       WHERE store_id = $1 AND product_id = $2 AND status IN ('ACTIVE','HELD') RETURNING id, user_id, qty, correlation_id`,
      [store, product],
    );
    await c.query('UPDATE stock SET epoch = epoch + 1, total = $3, available = $3, reserved = 0, sold = 0, version = version + 1, updated_at = now() WHERE store_id = $1 AND product_id = $2', [store, product, stock]);
    const s = (await c.query(`${SNAPSHOT} WHERE s.store_id = $1 AND s.product_id = $2`, [store, product])).rows[0];
    await enqueue(c, [
      ...voided.rows.map((r) => ({
        topic: TOPICS.reservations, type: 'ReservationReleased', key: stockKey(store, product), correlationId: r.correlation_id,
        data: { store_id: store, product_id: product, reservation_id: r.id, user_id: r.user_id, qty: r.qty, reason: 'stock_reset' },
      })),
      stockEvent(s),
    ]);
  });
}

/** Compares the counters with the reservation ledger they summarise. */
export async function audit(c: Pick<Db, 'query'>, store: string, product: string) {
  const { rows } = await c.query(
    `SELECT s.epoch, s.total, s.available, s.reserved, s.sold, s.version,
       coalesce(sum(r.qty) FILTER (WHERE r.status = 'CONFIRMED'), 0)::int AS ledger_sold,
       coalesce(sum(r.qty) FILTER (WHERE r.status IN ('ACTIVE','HELD')), 0)::int AS ledger_reserved
     FROM stock s LEFT JOIN reservations r ON r.store_id = s.store_id AND r.product_id = s.product_id AND r.epoch = s.epoch
     WHERE s.store_id = $1 AND s.product_id = $2 GROUP BY s.store_id, s.product_id`,
    [store, product],
  );
  const a = rows[0];
  if (!a) throw new AppError(404, 'UNKNOWN_PRODUCT', 'this store does not stock that product');
  return {
    ...a,
    oversold: Math.max(0, a.ledger_sold + a.ledger_reserved - a.total),
    consistent: a.ledger_sold === a.sold && a.ledger_reserved === a.reserved && a.available + a.reserved + a.sold === a.total,
  };
}
