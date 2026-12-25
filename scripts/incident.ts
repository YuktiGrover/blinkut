/**
 * Stages an incident and asks the copilot about it: npm run incident [inventory|provider]
 * Runs normal traffic, breaks one dependency for 40 s, then asks why checkout errors spiked at that time.
 * Leave two minutes between runs, or both incidents fall in the same window.
 * The copilot is not told what was broken; the script prints its answer next to the truth.
 */
import { randomUUID } from 'node:crypto';
import { call, checkout, ops, reserve, setup, sleep } from '../tests/helpers.ts';

const target = process.argv[2] === 'provider' ? 'provider' : 'inventory';
const RATE = 15;
const WARMUP = 50;
const FAULT = 40;
const d = await setup(5000, 1500);
const ready: { rid: string; u: number }[] = [];
let u = 0;
const stock = async () => {
  const me = u++ % d.users.length;
  const r = await reserve(d, me).catch(() => null);
  if (r?.status === 201) ready.push({ rid: r.body.reservation_id, u: me });
};
console.log('normal traffic...');
// Shoppers who already hold reservations when the fault starts, so checkout keeps being called.
for (let i = 0; i < 12; i++) await Promise.all(Array.from({ length: 60 }, stock));
const codes = new Map<string, number>();
const tick = setInterval(() => {
  for (let i = 0; i < RATE / 5; i++) {
    void stock();
    const x = ready.shift();
    if (x) void checkout(d, x.rid, randomUUID(), undefined, x.u).then((r) => { const k = `${phase}: ${r.status}`; codes.set(k, (codes.get(k) ?? 0) + 1); }).catch(() => {});
  }
}, 200);
let phase = 'before';
await sleep(WARMUP * 1000);
const at = new Date();
phase = 'during';
await ops('POST', 'chaos', target === 'inventory' ? { target, slow_ms: 6000, seconds: FAULT } : { target, error_rate: 0.95, seconds: FAULT });
const hhmm = new Intl.DateTimeFormat('en-GB', { timeZone: process.env.OPS_TZ ?? 'Asia/Kolkata', hour: '2-digit', minute: '2-digit' }).format(at);
console.log(`fault injected at ${hhmm}: ${target} ${target === 'inventory' ? 'transactions take 6 s' : 'fails 95% of calls'}`);
await sleep(FAULT * 1000 + 10_000);
clearInterval(tick);
console.log('checkout responses', Object.fromEntries(codes));
const q = target === 'inventory' ? `why did checkout errors spike at ${hhmm}?` : `why were orders not completing at ${hhmm}?`;
console.log(`\nQ: ${q}\n`);
const r = await call('POST', '/ops/api/ask', { token: process.env.OPS_TOKEN ?? 'dev-ops-token', body: { question: q } });
console.log(r.body.answer, `\n\n[engine: ${r.body.engine}]`);
const top = r.body.evidence.hypotheses[0]?.cause ?? '';
const right = (target === 'inventory' ? /inventory/i : /provider/i).test(top);
console.log(right ? '\nTop-ranked cause matches the injected fault.' : `\nMISS: top-ranked cause was "${top}"`);
process.exit(right ? 0 : 1);
