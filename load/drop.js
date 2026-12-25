/**
 * The 8 PM drop. PROFILE=full (default), sustained, hammer or smoke.
 *   browse: catalog reads   flash: reserve -> checkout -> poll until final
 * Errors are 5xx and dropped connections. 409 (sold out) and 429 (please wait) are correct answers.
 */
import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Gauge, Rate, Trend } from 'k6/metrics';
import { SharedArray } from 'k6/data';
import { uuidv4 } from './uuid.js';

const BASE = __ENV.BASE_URL || 'http://edge';
// smoke: quick check. sustained: everything sells at a steady rate. hammer: one product, demand far above
// supply. full: the whole 50,000 unit drop at once. Any single setting can be overridden from the environment.
const PROFILES = {
  smoke: { RESERVE_RPS: 200, BROWSE_RPS: 100, HOLD_SECONDS: 15, STORES: 2, PRODUCTS: 3, UNITS: 600, HOT_SHARE: 0.4, POLL_SHARE: 1 },
  sustained: { RESERVE_RPS: 500, BROWSE_RPS: 500, HOLD_SECONDS: 45, STORES: 5, PRODUCTS: 20, UNITS: 10000, HOT_SHARE: 0.4, POLL_SHARE: 0.1 },
  hammer: { RESERVE_RPS: 3000, BROWSE_RPS: 1500, HOLD_SECONDS: 45, STORES: 1, PRODUCTS: 1, UNITS: 2000, HOT_SHARE: 1, POLL_SHARE: 0.1 },
  full: { RESERVE_RPS: 3000, BROWSE_RPS: 1500, HOLD_SECONDS: 60, STORES: 5, PRODUCTS: 20, UNITS: 50000, HOT_SHARE: 0.4, POLL_SHARE: 0.1 },
};
const PROFILE = __ENV.PROFILE || 'full';
const SMOKE = PROFILE === 'smoke';
const n = (k) => Number(__ENV[k] || PROFILES[PROFILE][k]);
const RESERVE_RPS = n('RESERVE_RPS');
const BROWSE_RPS = n('BROWSE_RPS');
const HOLD = n('HOLD_SECONDS');
const STORES = n('STORES');
const PRODUCTS = n('PRODUCTS');
const UNITS = n('UNITS'); // across all stores and products
// One copy for all VUs. scripts/load.sh fetches these before k6 starts.
const tokens = new SharedArray('tokens', () => JSON.parse(open('./results/users.json')).users.map((u) => u.token));
const POLL_SHARE = n('POLL_SHARE'); // of orders followed to the end; teardown checks all of them
const HOT_SHARE = n('HOT_SHARE'); // of reserves aimed at one product in one store

const errors = new Rate('errors');
const oversold = new Gauge('oversold_units');
const inconsistent = new Gauge('ledger_mismatches');
const sold = new Gauge('units_sold');
const unresolved = new Gauge('orders_unresolved');
const cancelledAll = new Gauge('ledger_cancelled');
const confirmedAll = new Gauge('ledger_confirmed');
const reserved = new Counter('reserve_ok');
const soldOut = new Counter('reserve_sold_out');
const waited = new Counter('reserve_asked_to_wait');
const confirmed = new Counter('orders_confirmed');
const refused = new Counter('orders_cancelled');
const tReserve = new Trend('t_reserve', true);
const tBrowse = new Trend('t_browse', true);
const tCheckout = new Trend('t_checkout', true);
const tConfirm = new Trend('t_order_to_confirmed', true);

http.setResponseCallback(http.expectedStatuses({ min: 200, max: 499 }));

const ramp = (rps) => [{ target: rps, duration: '10s' }, { target: rps, duration: `${HOLD}s` }];
export const options = {
  setupTimeout: '180s',
  teardownTimeout: '180s',
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    browse: { executor: 'ramping-arrival-rate', exec: 'browse', startRate: 1, timeUnit: '1s', preAllocatedVUs: SMOKE ? 20 : 100, maxVUs: SMOKE ? 100 : 400, stages: ramp(BROWSE_RPS) },
    flash: { executor: 'ramping-arrival-rate', exec: 'flash', startRate: 1, timeUnit: '1s', preAllocatedVUs: SMOKE ? 100 : 1000, maxVUs: SMOKE ? 1000 : 2500, stages: ramp(RESERVE_RPS), gracefulStop: '45s' },
  },
  thresholds: {
    oversold_units: ['value==0'],
    ledger_mismatches: ['value==0'],
    orders_unresolved: ['value==0'],
    errors: ['rate<0.01'],
    t_reserve: ['p(95)<500'],
    t_browse: ['p(95)<200'],
  },
};

const json = { 'content-type': 'application/json' };
export function setup() {
  const run = uuidv4().slice(0, 6);
  const per = Math.floor(UNITS / (STORES * PRODUCTS));
  const items = [];
  for (let s = 0; s < STORES; s++)
    for (let p = 0; p < PRODUCTS; p++) {
      const it = { store_id: `load-${run}-${s}`, product_id: `drop-${p}` };
      const res = http.post(`${BASE}/api/eval/setup`, JSON.stringify(Object.assign({ stock: per, users: 0 }, it)), { headers: json, timeout: '60s' });
      if (res.status !== 200) throw new Error(`setup failed: ${res.status} ${res.body}`);
      items.push(it);
    }
  return { items };
}

const pick = (a) => a[Math.floor(Math.random() * a.length)];
const target = (d) => (Math.random() < HOT_SHARE ? d.items[0] : pick(d.items));
const note = (r) => errors.add(r.status === 0 || r.status >= 500);

export function browse(d) {
  const r = http.get(`${BASE}/api/stores/${target(d).store_id}/products`, { tags: { name: 'browse' } });
  note(r);
  tBrowse.add(r.timings.duration);
}

export function flash(d) {
  const auth = Object.assign({ authorization: `Bearer ${pick(tokens)}` }, json);
  const it = target(d);
  const body = JSON.stringify({ store_id: it.store_id, product_id: it.product_id, qty: 1 });
  let r;
  for (let i = 0; i < 4; i++) {
    r = http.post(`${BASE}/api/cart/reserve`, body, { headers: auth, tags: { name: 'reserve' } });
    note(r);
    tReserve.add(r.timings.duration);
    if (r.status !== 429 && r.status !== 503) break;
    waited.add(1);
    sleep(Number(r.headers['Retry-After'] || 1) + Math.random());
  }
  if (r.status === 409) soldOut.add(1);
  if (r.status !== 201) return;
  reserved.add(1);

  const key = uuidv4();
  const started = Date.now();
  let o;
  for (let i = 0; i < 5; i++) {
    o = http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: r.json('reservation_id') }), { headers: Object.assign({ 'idempotency-key': key }, auth), tags: { name: 'checkout' } });
    note(o);
    tCheckout.add(o.timings.duration);
    if (o.status !== 429 && o.status !== 503) break;
    sleep(Number(o.headers['Retry-After'] || 1));
  }
  if (!check(o, { 'checkout accepted': (x) => x.status === 201 })) return;
  if (Math.random() >= POLL_SHARE) return;
  const id = o.json('id');
  for (let i = 0; i < 40; i++) {
    sleep(1);
    const s = http.get(`${BASE}/api/orders/${id}`, { headers: auth, tags: { name: 'order' } });
    note(s);
    const status = s.status === 200 ? s.json('status') : '';
    if (status === 'CONFIRMED') {
      confirmed.add(1);
      tConfirm.add(Date.now() - started);
      return;
    }
    if (status === 'CANCELLED' || status === 'REFUNDED') return refused.add(1);
  }
}

export function teardown(d) {
  let pending = 0;
  let sum;
  // Let in-flight payments settle, then ask both ledgers.
  for (let i = 0; i < 45; i++) {
    sum = { over: 0, bad: 0, sold: 0, confirmed: 0, cancelled: 0 };
    pending = 0;
    for (const it of d.items) {
      const a = http.get(`${BASE}/api/eval/audit?store_id=${it.store_id}&product_id=${it.product_id}`).json();
      sum.over += a.inventory.oversold;
      sum.bad += a.inventory.consistent ? 0 : 1;
      sum.sold += a.inventory.sold;
      const by = a.orders.by_status;
      for (const s of ['PENDING_PAYMENT', 'PAID', 'REFUND_PENDING']) pending += by[s] ? by[s].orders : 0;
      sum.confirmed += by.CONFIRMED ? by.CONFIRMED.orders : 0;
      sum.cancelled += (by.CANCELLED ? by.CANCELLED.orders : 0) + (by.REFUNDED ? by.REFUNDED.orders : 0);
      const units = by.CONFIRMED ? by.CONFIRMED.units : 0;
      if (pending === 0 && units !== a.inventory.sold) sum.bad += 1;
    }
    if (pending === 0) break;
    sleep(2);
  }
  oversold.add(sum.over);
  inconsistent.add(sum.bad);
  sold.add(sum.sold);
  confirmedAll.add(sum.confirmed);
  cancelledAll.add(sum.cancelled);
  unresolved.add(pending);
}

export function handleSummary(data) {
  const m = data.metrics;
  const v = (k, f, dflt = 0) => (m[k] && m[k].values[f] !== undefined ? m[k].values[f] : dflt);
  const ms = (k) => `${v(k, 'med').toFixed(1)} | ${v(k, 'p(95)').toFixed(1)} | ${v(k, 'p(99)').toFixed(1)}`;
  const failed = Object.entries(m).flatMap(([k, x]) => Object.entries(x.thresholds || {}).filter(([, t]) => !t.ok).map(([t]) => `${k} ${t}`));
  const active = 10 + HOLD;
  const md = `# Load test: ${PROFILE} profile

Target: ${RESERVE_RPS} reserves/s and ${BROWSE_RPS} catalog reads/s, ${HOT_SHARE * 100}% of reserves on one product in one store, ${UNITS} units, ${tokens.length} users, 10 s ramp and ${HOLD} s hold.

| Result | Value |
|---|---|
| **Units oversold** | **${v('oversold_units', 'value')}** |
| Ledger mismatches | ${v('ledger_mismatches', 'value')} |
| Orders left unresolved | ${v('orders_unresolved', 'value')} |
| HTTP requests | ${v('http_reqs', 'count')} |
| Requests per second (over ramp and hold) | ${(v('http_reqs', 'count') / active).toFixed(0)} |
| Error rate (5xx and connection failures) | ${(v('errors', 'rate') * 100).toFixed(3)}% |
| Iterations k6 could not start | ${v('dropped_iterations', 'count')} |
| Reserved / sold out / asked to wait | ${v('reserve_ok', 'count')} / ${v('reserve_sold_out', 'count')} / ${v('reserve_asked_to_wait', 'count')} |
| Orders confirmed / cancelled or refunded (order ledger) | ${v('ledger_confirmed', 'value')} / ${v('ledger_cancelled', 'value')} |
| Units sold (inventory ledger) | ${v('units_sold', 'value')} |

| Latency (ms) | p50 | p95 | p99 |
|---|---|---|---|
| Reserve | ${ms('t_reserve')} |
| Catalog read | ${ms('t_browse')} |
| Checkout | ${ms('t_checkout')} |
| Checkout to CONFIRMED, seen by polling every second | ${ms('t_order_to_confirmed')} |

Thresholds: ${failed.length ? `FAILED: ${failed.join(', ')}` : 'all passed'}
`;
  return { stdout: `\n${md}\n`, [`/load/results/${PROFILE}.md`]: md, [`/load/results/${PROFILE}.json`]: JSON.stringify(data, null, 1) };
}
