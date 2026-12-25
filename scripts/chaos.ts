/**
 * Chaos test against the local stack: npm run chaos
 *   1. SIGKILL every inventory process while paid orders are waiting for it, then bring them back.
 *   2. SIGKILL one of two checkout processes mid-saga and leave it dead until the other finishes.
 * Passes only if every order ends in a final state, nothing is sold twice, and nobody is told twice.
 */
import assert from 'node:assert/strict';
import { audit, checkout, compose, internal, order, reserve, setup, sleep, sql, until, type Drop } from '../tests/helpers.ts';

const N = Number(process.env.ORDERS ?? 200);
const say = (m: string) => console.log(`${new Date().toLocaleTimeString()}  ${m}`);
const tally = async (d: Drop, ids: string[]) => {
  const s = await Promise.all(ids.map(async (id, i) => (await order(d, id, i).catch(() => null))?.body.status ?? 'unreachable'));
  return Object.fromEntries([...Map.groupBy(s, (x) => x)].map(([k, v]) => [k, v.length])) as Record<string, number>;
};

async function run(title: string, disrupt: (d: Drop, ids: string[]) => Promise<void>) {
  say(`== ${title}`);
  const d = await setup(N, N);
  const rids = await Promise.all(d.users.map(async (_, i) => (await reserve(d, i)).body.reservation_id as string));
  const ids = await Promise.all(rids.map(async (r, i) => (await checkout(d, r, `chaos-${i}`, 'pm_success', i)).body.id as string));
  assert.ok(ids.every(Boolean), 'all checkouts accepted');
  await disrupt(d, ids);
  const t = Date.now();
  await until('every order to be confirmed', async () => (await tally(d, ids)).CONFIRMED === N, 120_000);
  say(`all ${N} orders confirmed ${((Date.now() - t) / 1000).toFixed(1)} s after recovery began`);

  const a = (await until('counters to settle', async () => { const x = await audit(d); return x.inventory.sold === N && x; })) as any;
  assert.deepEqual([a.inventory.oversold, a.inventory.consistent, a.inventory.sold], [0, true, N]);
  const list = ids.map((i) => `'${i}'`).join(',');
  await until('notifications', async () => sql('notifier', `SELECT count(*) FROM notifications WHERE order_id IN (${list})`) === String(N), 30_000);
  assert.equal(sql('notifier', `SELECT count(*) FROM (SELECT order_id FROM notifications WHERE order_id IN (${list}) GROUP BY 1 HAVING count(*) > 1) x`), '0');
  for (const id of ids.slice(0, 5)) assert.equal(internal(`http://provider:8080/internal/ledger/${id}`).captured, 1);
  say(`verified: ${N} sold, 0 oversold, ledger consistent, one notification each, one charge each (5 sampled)\n`);
}

await run('kill every inventory consumer while orders are being paid', async (d, ids) => {
  compose('kill', '-s', 'KILL', 'inventory');
  say('inventory killed');
  await sleep(6000);
  const t = await tally(d, ids);
  say(`6 s later: ${JSON.stringify(t)}  (paid orders wait in the log; nothing is lost or failed)`);
  assert.ok((t.PAID ?? 0) > 0, 'some orders must be caught mid-flow for this to prove anything');
  compose('start', 'inventory');
  say('inventory restarted');
});
await run('kill one of two checkout processes mid-saga, leave it dead', async () => {
  const [victim] = compose('ps', '-q', 'checkout').trim().split('\n');
  const { execFileSync } = await import('node:child_process');
  execFileSync('docker', ['kill', '-s', 'KILL', victim!]);
  say('one checkout process killed; the other takes over its partitions, outbox lock and timers');
});
compose('up', '-d', '--wait');
say('PASSED');
process.exit(0);
