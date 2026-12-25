import { Kafka, logLevel, Partitioners, type Consumer, type KafkaMessage, type Producer } from 'kafkajs';
import { sleep, withCorrelation } from './context.ts';
import { isTransient } from './db.ts';
import { INSTANCE, SERVICE, str } from './env.ts';
import { assertEvent, dlqTopic, TOPICS, type EventEnvelope } from './events.ts';
import { log } from './log.ts';
import { consumerEvents, consumerLag, eventDelay } from './metrics.ts';

export const kafka = new Kafka({
  clientId: `${SERVICE}-${INSTANCE}`,
  brokers: str('KAFKA_BROKERS', 'localhost:19092').split(','),
  logLevel: logLevel.ERROR,
  logCreator: () => (e) => log.warn(`kafka: ${e.log.message}`, { code: 'KAFKA_CLIENT', detail: String((e.log as { error?: unknown }).error ?? '') }),
  retry: { retries: 12, initialRetryTime: 200, maxRetryTime: 5000 },
});

const PARTITIONS = 12;
export async function ensureTopics(): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const have = new Set(await admin.listTopics());
    const WEEK = String(7 * 86_400_000);
    const topics = Object.values(TOPICS).flatMap((t) => [
      {
        topic: t,
        numPartitions: PARTITIONS,
        // Stock events are full snapshots: compaction keeps the newest per key, so replay is bounded.
        configEntries:
          t === TOPICS.stock ? [{ name: 'cleanup.policy', value: 'compact' }] : [{ name: 'retention.ms', value: WEEK }],
      },
      { topic: dlqTopic(t), numPartitions: 1, configEntries: [{ name: 'retention.ms', value: WEEK }] },
    ]);
    const missing = topics.filter((t) => !have.has(t.topic));
    if (missing.length) await admin.createTopics({ topics: missing, waitForLeaders: true }).catch((err) => log.info('topics already being created', { detail: String(err) }));
  } finally {
    await admin.disconnect();
  }
}

export async function createProducer(): Promise<Producer> {
  const p = kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner, idempotent: true, maxInFlightRequests: 1 });
  await p.connect();
  return p;
}

export interface ConsumerOptions {
  groupId: string;
  topics: string[];
  producer: Producer; // for the DLQ
  /** Must be idempotent and all-or-nothing: it is called again with the same events after a failure. */
  handle: (events: EventEnvelope[]) => Promise<void>;
  attempts?: number;
}

/**
 * At-least-once consumer. Offsets move only after the handler commits.
 * - infrastructure down -> retry the batch forever (natural backpressure, nothing is lost)
 * - bad message -> isolate it, retry a few times, then park it in <topic>.dlq and carry on
 */
export async function runConsumer(o: ConsumerOptions): Promise<Consumer> {
  const attempts = o.attempts ?? 3;
  const consumer = kafka.consumer({ groupId: o.groupId, sessionTimeout: 10_000, heartbeatInterval: 2000, maxWaitTimeInMs: 100, retry: { retries: 1e9, maxRetryTime: 5000 } });
  await consumer.connect();
  await consumer.subscribe({ topics: o.topics, fromBeginning: true });

  await consumer.run({
    partitionsConsumedConcurrently: 6,
    eachBatch: async ({ batch, heartbeat, isRunning, isStale }) => {
      const { topic, partition } = batch;
      const alive = () => isRunning() && !isStale();
      const park = async (m: KafkaMessage, err: unknown) => {
        await o.producer.send({
          topic: dlqTopic(topic),
          messages: [{ key: m.key, value: m.value, headers: { 'x-original-topic': topic, 'x-group': o.groupId, 'x-error': String((err as Error)?.message ?? err).slice(0, 500), 'x-failed-at': new Date().toISOString(), 'x-origin': `${partition}/${m.offset}` } }],
        });
        consumerEvents.inc({ group: o.groupId, topic, outcome: 'dead_letter' });
        log.error('event dead-lettered', { err, code: 'DEAD_LETTER', topic, group: o.groupId, offset: m.offset });
      };

      /** Runs until success or a non-transient error; throws only the latter (or when we lose the partition). */
      const persist = async (events: EventEnvelope[]) => {
        for (let wait = 200; ; wait = Math.min(wait * 2, 5000)) {
          try {
            return await o.handle(events);
          } catch (err) {
            if (!isTransient(err)) throw err;
            log.warn('consumer blocked on a dependency, will retry', { err, group: o.groupId, topic });
            consumerEvents.inc({ group: o.groupId, topic, outcome: 'retry' });
            await sleep(wait);
            await heartbeat();
            if (!alive()) throw new Error('partition revoked while retrying');
          }
        }
      };

      const good: Array<{ m: KafkaMessage; e: EventEnvelope }> = [];
      for (const m of batch.messages) {
        if (!m.value) continue; // compaction tombstone
        try {
          const e: unknown = JSON.parse(m.value.toString());
          assertEvent(e);
          good.push({ m, e });
        } catch (err) {
          await park(m, err);
        }
      }
      for (let i = 0; i < good.length; i += 500) {
        // Throw, not return: a clean return would mark the unprocessed rest as done.
        if (!alive()) throw new Error('partition revoked mid-batch');
        const chunk = good.slice(i, i + 500);
        try {
          await persist(chunk.map((x) => x.e));
        } catch (err) {
          if (!alive()) throw err;
          log.warn('batch failed, isolating events', { err, group: o.groupId, topic, size: chunk.length });
          for (const { m, e } of chunk) {
            for (let n = 1; ; n++) {
              try {
                await withCorrelation(e.correlation_id, () => persist([e]));
                break;
              } catch (one) {
                if (!alive()) throw one;
                if (n >= attempts) {
                  await park(m, one);
                  break;
                }
                await sleep(100 * 2 ** n);
              }
            }
            await heartbeat();
          }
        }
        const now = Date.now();
        for (const { e } of chunk) eventDelay.observe({ group: o.groupId }, Math.max(0, now - Date.parse(e.occurred_at)) / 1000);
        consumerEvents.inc({ group: o.groupId, topic, outcome: 'ok' }, chunk.length);
        await heartbeat();
      }
      consumerLag.set({ group: o.groupId, topic, partition: String(partition) }, Math.max(0, Number(batch.highWatermark) - Number(batch.lastOffset()) - 1));
    },
  });
  return consumer;
}
