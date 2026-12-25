import type { PaymentNotice } from './saga.ts';

const UUID = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;
const PAID = new Set(['succeeded', 'success', 'successful', 'paid', 'captured', 'completed', 'confirmed']);
const FAILED = new Set(['failed', 'failure', 'unsuccessful', 'declined', 'cancelled', 'canceled', 'error', 'expired']);
const pick = (o: any, ...keys: string[]): string | undefined => {
  for (const k of keys) if (typeof o?.[k] === 'string' && o[k]) return o[k];
  return undefined;
};

/**
 * Our provider sends { id, type: "payment.succeeded" | "payment.failed", data: { order_id, payment_id, ... } }.
 * Flat bodies such as { event_id, order_id, status: "success" } are accepted too, since the brief fixes
 * the signature but not the body. Without an id, the body hash is the dedupe key.
 */
export function parsePaymentEvent(body: any, bodyHash: string): PaymentNotice | null {
  const d = body?.data?.object ?? body?.data ?? body;
  const orderId = pick(d, 'order_id', 'orderId') ?? pick(body, 'order_id', 'orderId');
  // Exact words only. A pattern would read "unpaid" or "unsuccessful" as money received.
  const word = (pick(body, 'type', 'event', 'event_type') ?? pick(d, 'status') ?? pick(body, 'status') ?? '').toLowerCase().split(/[._]/).pop()!;
  const outcome = PAID.has(word) ? 'succeeded' : FAILED.has(word) ? 'failed' : null;
  if (!orderId || !UUID.test(orderId) || !outcome) return null;
  return {
    eventId: pick(body, 'id', 'event_id', 'eventId') ?? `body:${bodyHash}`,
    orderId,
    paymentId: pick(d, 'payment_id', 'paymentId'),
    outcome,
    code: pick(d, 'code', 'reason'),
    retriable: d?.retriable === true,
  };
}
