import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';

export const BASE = process.env.BASE_URL ?? 'http://localhost:8080';
export const OPS = process.env.OPS_TOKEN ?? 'dev-ops-token';
export const SECRET = process.env.WEBHOOK_SECRET ?? 'whsec_aiopen_r2_test';
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export interface Res {
  status: number;
  headers: Headers;
  body: any;
}
export async function call(method: string, path: string, o: { token?: string; body?: unknown; raw?: string; headers?: Record<string, string> } = {}): Promise<Res> {
  const res = await fetch(BASE + path, {
    method,
    headers: { ...(o.token && { authorization: `Bearer ${o.token}` }), ...((o.body !== undefined || o.raw !== undefined) && { 'content-type': 'application/json' }), ...o.headers },
    body: o.raw ?? (o.body === undefined ? undefined : JSON.stringify(o.body)),
  });
  const text = await res.text();
  let body: any = text;
  try {
    body = JSON.parse(text);
  } catch {}
  return { status: res.status, headers: res.headers, body };
}

export interface Drop {
  store_id: string;
  product_id: string;
  users: { id: string; token: string }[];
}
export async function setup(stock: number, users = 1, ids: Partial<Pick<Drop, 'store_id' | 'product_id'>> = {}): Promise<Drop> {
  const d = { store_id: `t-${randomUUID().slice(0, 8)}`, product_id: `p-${randomUUID().slice(0, 8)}`, ...ids };
  const r = await call('POST', '/api/eval/setup', { body: { ...d, stock, users } });
  if (r.status !== 200) throw new Error(`setup failed: ${JSON.stringify(r.body)}`);
  return { ...d, users: r.body.users };
}
export const reserve = (d: Drop, u = 0, extra: Record<string, unknown> = {}, headers: Record<string, string> = {}) =>
  call('POST', '/api/cart/reserve', { token: d.users[u]!.token, body: { store_id: d.store_id, product_id: d.product_id, qty: 1, ...extra }, headers });
export const checkout = (d: Drop, reservation_id: string, key: string = randomUUID(), payment_method?: string, u = 0) =>
  call('POST', '/api/checkout', { token: d.users[u]!.token, body: { reservation_id, payment_method }, headers: { 'idempotency-key': key } });
export const order = (d: Drop, id: string, u = 0) => call('GET', `/api/orders/${id}`, { token: d.users[u]!.token });
export const audit = async (d: Drop) => (await call('GET', `/api/eval/audit?store_id=${d.store_id}&product_id=${d.product_id}`)).body;
export const ops = (method: string, path: string, body?: unknown) => call(method, `/ops/api/${path}`, { token: OPS, body });

export async function until<T>(what: string, fn: () => Promise<T | false | undefined | null>, ms = 15_000): Promise<T> {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
    await sleep(150);
  }
}
export const reaches = (d: Drop, id: string, status: string, ms?: number, u = 0) =>
  until(`order ${id} to be ${status}`, async () => {
    const o = (await order(d, id, u)).body;
    return o.status === status && o;
  }, ms);

export const compose = (...args: string[]) => execFileSync('docker', ['compose', ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
export const sql = (db: string, q: string) => compose('exec', '-T', 'postgres', 'psql', '-U', 'blinkut', '-d', db, '-Atc', q).trim();
/** Calls an endpoint that the edge does not expose, from inside the network. */
export const internal = (url: string) =>
  JSON.parse(compose('exec', '-T', 'ops', 'node', '-e', `fetch(${JSON.stringify(url)},{headers:{'x-internal-token':process.env.INTERNAL_TOKEN}}).then(r=>r.text()).then(t=>console.log(t))`));
