import { migrate, pool } from '../shared/db.ts';
import { TOPICS } from '../shared/events.ts';
import { createApp, onShutdown, start } from '../shared/http.ts';
import { createProducer, ensureTopics, runConsumer } from '../shared/kafka.ts';
import { log } from '../shared/log.ts';
import { counter } from '../shared/metrics.ts';

const TEMPLATES: Record<string, string> = {
  OrderConfirmed: 'Your order is confirmed and being packed.',
  OrderCancelled: 'Your order was cancelled. Any payment that still goes through will be refunded.',
  OrderRefunded: 'We could not complete your order. Your refund is on its way.',
};
const sent = counter('notifications_sent_total', 'Notifications sent', ['template']);

await migrate(`CREATE TABLE IF NOT EXISTS notifications (
  event_id uuid PRIMARY KEY, order_id uuid NOT NULL, user_id text NOT NULL, template text NOT NULL, body text NOT NULL, sent_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (order_id, template)
)`);
await ensureTopics();
const producer = await createProducer();
const consumer = await runConsumer({
  groupId: 'notifier',
  topics: [TOPICS.orders],
  producer,
  handle: async (events) => {
    const todo = events.filter((e) => TEMPLATES[e.type]);
    if (!todo.length) return;
    // The row is the send (a mock channel), so insert-once means notify-once.
    const { rows } = await pool.query(
      `INSERT INTO notifications (event_id, order_id, user_id, template, body)
       SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::text[]) ON CONFLICT DO NOTHING RETURNING order_id, template`,
      [todo.map((e) => e.event_id), todo.map((e) => e.data.order_id), todo.map((e) => e.data.user_id), todo.map((e) => e.type), todo.map((e) => TEMPLATES[e.type])],
    );
    const cid = new Map(todo.map((e) => [e.data.order_id, e.correlation_id]));
    for (const r of rows) {
      sent.inc({ template: r.template });
      log.info('notification sent', { order_id: r.order_id, template: r.template, correlation_id: cid.get(r.order_id) });
    }
  },
});

const app = createApp({ ready: () => pool.query('SELECT 1') });
app.get<{ Params: { orderId: string } }>('/internal/notifications/:orderId', async (req) => ({
  notifications: (await pool.query('SELECT template, body, sent_at FROM notifications WHERE order_id = $1 ORDER BY sent_at', [req.params.orderId])).rows,
}));
onShutdown(async () => {
  await consumer.disconnect();
  await producer.disconnect();
});
await start(app);
