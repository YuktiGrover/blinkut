import { AsyncLocalStorage } from 'node:async_hooks';
import { randomBytes, randomUUID } from 'node:crypto';

/** Correlation id follows a request across HTTP hops, outbox rows and events. */
const als = new AsyncLocalStorage<{ correlationId: string }>();

export const correlationId = (): string | undefined => als.getStore()?.correlationId;
export const enterCorrelation = (id: string): void => als.enterWith({ correlationId: id });
export const withCorrelation = <T>(id: string, fn: () => T): T => als.run({ correlationId: id }, fn);
export const newCorrelationId = (): string => randomUUID();

export const cleanCorrelationId = (v: unknown): string =>
  typeof v === 'string' && /^[\w.:-]{6,80}$/.test(v) ? v : newCorrelationId();

/** UUIDv7: time ordered, so primary-key inserts stay at the right edge of the B-tree. */
export function uuidv7(now = Date.now()): string {
  const b = randomBytes(16);
  b.writeUIntBE(now, 0, 6);
  b[6] = (b[6]! & 0x0f) | 0x70;
  b[8] = (b[8]! & 0x3f) | 0x80;
  const h = b.toString('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
