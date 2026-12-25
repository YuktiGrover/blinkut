/**
 * Dead-letter tool. Runs inside the ops container: npm run dlq -- <command>
 *   list                 show parked events
 *   replay [topic]       send parked events back to their original topic (each is replayed once)
 *   inject <orders|stock|reservations>   publish a malformed event, to demonstrate the flow
 */
import { randomUUID } from 'node:crypto';
import { sleep } from '../src/shared/context.ts';
import { dlqTopic, TOPICS } from '../src/shared/events.ts';
import { createProducer, kafka } from '../src/shared/kafka.ts';

const [cmd = 'list', arg] = process.argv.slice(2);
const topics = Object.values(TOPICS).filter((t) => !arg || cmd === 'inject' || t === arg || t.includes(arg)).map(dlqTopic);

/** Reads each DLQ from the group's position to the current end, then stops. */
async function drain(groupId: string, commit: boolean, each: (topic: string, m: { offset: string; key: Buffer | null; value: Buffer | null; headers: Record<string, string> }) => Promise<void>): Promise<number> {
  const admin = kafka.admin();
  await admin.connect();
  const targets = new Map<string, number>();
  for (const topic of topics) {
    const [end] = await admin.fetchTopicOffsets(topic);
    const [pos] = commit ? (await admin.fetchOffsets({ groupId, topics: [topic] }))[0]!.partitions : [{ offset: '-1' }];
    const from = Math.max(Number(end!.low), Number(pos?.offset ?? -1));
    if (Number(end!.high) > from) targets.set(topic, Number(end!.high));
  }
  await admin.disconnect();
  if (!targets.size) return 0;
  const consumer = kafka.consumer({ groupId });
  let n = 0;
  await consumer.connect();
  await consumer.subscribe({ topics: [...targets.keys()], fromBeginning: true });
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const end = targets.get(topic);
      if (end === undefined || Number(message.offset) >= end) return;
      const headers = Object.fromEntries(Object.entries(message.headers ?? {}).map(([k, v]) => [k, String(v)]));
      await each(topic, { offset: message.offset, key: message.key, value: message.value, headers });
      n++;
      if (commit) await consumer.commitOffsets([{ topic, partition, offset: String(Number(message.offset) + 1) }]);
      if (Number(message.offset) + 1 >= end) targets.delete(topic);
    },
  });
  for (let i = 0; targets.size && i < 300; i++) await sleep(100);
  await consumer.disconnect();
  return n;
}

if (cmd === 'list') {
  const n = await drain(`dlq-list-${randomUUID()}`, false, async (topic, m) => {
    console.log(JSON.stringify({ topic, offset: m.offset, failed_at: m.headers['x-failed-at'], group: m.headers['x-group'], error: m.headers['x-error'], value: m.value?.toString().slice(0, 200) }));
  });
  console.log(`${n} dead-lettered event(s)`);
} else if (cmd === 'replay') {
  const producer = await createProducer();
  const n = await drain('dlq-replayer', true, async (topic, m) => {
    // Every group on the topic sees it again. That is safe because every consumer is idempotent.
    await producer.send({ topic: m.headers['x-original-topic'] ?? topic.replace(/\.dlq$/, ''), messages: [{ key: m.key, value: m.value, headers: { 'x-replayed-from': `${topic}/${m.offset}` } }] });
  });
  await producer.disconnect();
  console.log(`${n} event(s) replayed. Any that still fail will be parked again.`);
} else if (cmd === 'inject') {
  const topic = TOPICS[(arg ?? 'orders') as keyof typeof TOPICS];
  const producer = await createProducer();
  await producer.send({ topic, messages: [{ key: 'poison', value: JSON.stringify({ type: 'OrderPaid', note: 'missing every required field' }) }] });
  await producer.disconnect();
  console.log(`malformed event published to ${topic}`);
} else {
  console.error('usage: dlq list | replay [topic] | inject <orders|stock|reservations>');
  process.exit(1);
}
process.exit(0);
