import { readdirSync, readFileSync } from 'node:fs';
import { Ajv, type ValidateFunction } from 'ajv';
import addFormats from 'ajv-formats';

export const TOPICS = {
  stock: 'inventory.stock.v1',
  reservations: 'inventory.reservations.v1',
  orders: 'orders.events.v1',
} as const;
export type Topic = (typeof TOPICS)[keyof typeof TOPICS];
export const dlqTopic = (topic: string) => `${topic}.dlq`;

export interface EventEnvelope<T = Record<string, any>> {
  event_id: string;
  type: string;
  version: number;
  occurred_at: string;
  correlation_id: string;
  producer: string;
  key: string;
  data: T;
}

const dir = new URL('../../contracts/events/', import.meta.url);
const ajv = new Ajv({ strict: false });
(addFormats as unknown as (a: Ajv) => void)(ajv);
const validators = new Map<string, ValidateFunction>();
for (const f of readdirSync(dir)) {
  const schema = JSON.parse(readFileSync(new URL(f, dir), 'utf8'));
  validators.set(schema.title, ajv.compile(schema));
}
export const eventTypes = (): string[] => [...validators.keys()];

/** The JSON Schemas in contracts/ are enforced, not just documentation. */
export function assertEvent(e: unknown): asserts e is EventEnvelope {
  const type = (e as { type?: string } | null)?.type ?? '';
  const v = validators.get(type);
  if (!v) throw new Error(`unknown event type "${type}"`);
  if (!v(e)) throw new Error(`${type} violates its schema: ${ajv.errorsText(v.errors)}`);
}
