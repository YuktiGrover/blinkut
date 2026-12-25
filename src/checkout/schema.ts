export const DDL = `
CREATE TABLE IF NOT EXISTS orders (
  id             uuid PRIMARY KEY,
  user_id        text NOT NULL,
  reservation_id uuid NOT NULL UNIQUE,      -- one order per reservation, whatever keys the client sends
  store_id       text NOT NULL,
  product_id     text NOT NULL,
  qty            int NOT NULL,
  amount_paise   bigint NOT NULL,
  payment_method text NOT NULL,
  status         text NOT NULL CHECK (status IN ('PENDING_PAYMENT','PAID','CONFIRMED','CANCELLED','REFUND_PENDING','REFUNDED')),
  reason         text,
  attempt        int NOT NULL DEFAULT 1,
  payment_id     text,
  deadline_at    timestamptz NOT NULL,
  next_action_at timestamptz,               -- saga timer; NULL when nothing is due
  correlation_id text NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now(),
  updated_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_due ON orders (next_action_at) WHERE next_action_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS orders_product ON orders (store_id, product_id, status);
CREATE TABLE IF NOT EXISTS idempotency_keys (
  user_id text NOT NULL, key text NOT NULL, request_hash text NOT NULL, order_id uuid NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (user_id, key)
);
CREATE TABLE IF NOT EXISTS webhook_events (
  event_id text PRIMARY KEY, order_id uuid, type text NOT NULL, received_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS refunds (
  payment_id text PRIMARY KEY, order_id uuid NOT NULL, status text NOT NULL DEFAULT 'PENDING',
  attempts int NOT NULL DEFAULT 0, next_action_at timestamptz DEFAULT now(), created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS refunds_due ON refunds (next_action_at) WHERE next_action_at IS NOT NULL;
`;
