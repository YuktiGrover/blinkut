export const DDL = `
CREATE TABLE IF NOT EXISTS stores (
  store_id text PRIMARY KEY, name text NOT NULL, lat float8 NOT NULL, lng float8 NOT NULL
);
CREATE TABLE IF NOT EXISTS products (
  product_id text PRIMARY KEY, name text NOT NULL, price_paise int NOT NULL CHECK (price_paise >= 0)
);
-- The source of truth. The CHECKs make overselling impossible to commit, whatever the code does.
CREATE TABLE IF NOT EXISTS stock (
  store_id   text NOT NULL REFERENCES stores,
  product_id text NOT NULL REFERENCES products,
  epoch      int NOT NULL DEFAULT 1,
  total      int NOT NULL,
  available  int NOT NULL CHECK (available >= 0),
  reserved   int NOT NULL DEFAULT 0 CHECK (reserved >= 0),
  sold       int NOT NULL DEFAULT 0 CHECK (sold >= 0),
  version    bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id),
  CONSTRAINT stock_adds_up CHECK (available + reserved + sold = total)
) WITH (fillfactor = 50);
CREATE INDEX IF NOT EXISTS stock_by_product ON stock (product_id);
CREATE TABLE IF NOT EXISTS reservations (
  id             uuid PRIMARY KEY,
  store_id       text NOT NULL,
  product_id     text NOT NULL,
  epoch          int NOT NULL,
  user_id        text NOT NULL,
  qty            int NOT NULL CHECK (qty > 0),
  price_paise    int NOT NULL,
  status         text NOT NULL CHECK (status IN ('ACTIVE','HELD','CONFIRMED','RELEASED','EXPIRED')),
  expires_at     timestamptz NOT NULL,
  idem_key       text,
  order_id       uuid,
  correlation_id text,
  created_at     timestamptz NOT NULL DEFAULT now(),
  updated_at     timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS reservations_idem ON reservations (user_id, idem_key) WHERE idem_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS reservations_due ON reservations (expires_at) WHERE status IN ('ACTIVE','HELD');
CREATE INDEX IF NOT EXISTS reservations_open ON reservations (store_id, product_id) WHERE status IN ('ACTIVE','HELD');
`;
