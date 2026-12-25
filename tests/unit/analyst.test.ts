import assert from 'node:assert/strict';
import { test } from 'node:test';
process.env.OPS_TZ = 'Asia/Kolkata';
const { parseWindow, rank, explain, median } = await import('../../src/ops/analyst.ts');

const now = new Date('2026-12-25T16:00:00Z'); // 21:30 IST
const iso = (w: { from: Date; to: Date }) => [w.from.toISOString(), w.to.toISOString()];

test('times are read in the operator time zone', () => {
  assert.deepEqual(iso(parseWindow('why did checkout errors spike at 20:03?', now)), ['2026-12-25T14:32:45.000Z', '2026-12-25T14:36:00.000Z']);
  assert.deepEqual(iso(parseWindow('errors at 8:03 pm', now)), ['2026-12-25T14:32:45.000Z', '2026-12-25T14:36:00.000Z']);
  assert.deepEqual(iso(parseWindow('between 20:00 and 20:10', now)), ['2026-12-25T14:30:00.000Z', '2026-12-25T14:40:00.000Z']);
  assert.deepEqual(iso(parseWindow('last 15 minutes', now)), ['2026-12-25T15:45:00.000Z', now.toISOString()]);
});
test('a time still ahead today means yesterday', () => {
  assert.equal(parseWindow('what broke at 23:00', now).from.toISOString(), '2026-12-24T17:29:45.000Z');
});

const f = (signal: string, series: string, peak: number, baseline = 0) => ({ signal, label: signal, series, baseline, peak, peak_at: '20:03:10', unit: '', ratio: null });
test('slow inventory outranks the symptoms it causes', () => {
  const h = rank([f('inventory_tx', 'inventory', 5), f('upstream_fail', 'checkout inventory timeout', 40), f('breaker', 'checkout inventory', 1), f('traffic', 'gateway', 900, 300)], []);
  assert.match(h[0]!.cause, /Inventory was slow/);
});
test('a provider outage is not blamed on inventory', () => {
  const h = rank([f('payments_bad', 'provider_error', 12), f('upstream_fail', 'checkout payment-provider timeout', 12), f('cancelled', 'CANCELLED payment_timeout', 3)], []);
  assert.match(h[0]!.cause, /payment provider/);
});
test('quiet window says so', () => {
  const e = { question: '', timezone: 'Asia/Kolkata', window: { from: '', to: '', local: 'x' }, baseline: { from: '', to: '' }, findings: [], log_groups: [], sample_trace: null, hypotheses: [] };
  assert.match(explain(e), /Nothing unusual/);
});
test('an earlier incident in the lookback does not raise the baseline', () => {
  assert.equal(median([0, 0, 0, 40, 40, 0, 0]), 0);
  assert.equal(median([]), 0);
});
