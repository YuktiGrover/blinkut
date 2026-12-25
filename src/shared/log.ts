import { correlationId } from './context.ts';
import { INSTANCE, SERVICE, str } from './env.ts';

export type Level = 'debug' | 'info' | 'warn' | 'error';
export interface LogRecord {
  ts: string;
  level: Level;
  service: string;
  instance: string;
  correlation_id?: string;
  msg: string;
  [field: string]: unknown;
}

const OPS_URL = str('OPS_URL', '');
const INTERNAL_TOKEN = str('INTERNAL_TOKEN', 'dev-internal-token');
const MAX_BUFFER = 5000;
let buffer: LogRecord[] = [];
let dropped = 0;

function emit(level: Level, msg: string, fields: Record<string, unknown> = {}): void {
  const { err, ...rest } = fields;
  const rec: LogRecord = {
    ts: new Date().toISOString(),
    level,
    service: SERVICE,
    instance: INSTANCE,
    correlation_id: correlationId(),
    msg,
    ...rest,
  };
  if (err !== undefined) {
    const e = err as { message?: string; code?: string; stack?: string };
    rec.error = e?.message ?? String(err);
    rec.code ??= e?.code;
    if (level === 'error') rec.stack = e?.stack;
  }
  process.stdout.write(JSON.stringify(rec) + '\n');
  if (!OPS_URL) return;
  // Shipping logs must never hurt the request path: bounded buffer, drop when full.
  if (buffer.length < MAX_BUFFER) buffer.push(rec);
  else dropped++;
}

export const log = {
  info: (msg: string, f?: Record<string, unknown>) => emit('info', msg, f),
  warn: (msg: string, f?: Record<string, unknown>) => emit('warn', msg, f),
  error: (msg: string, f?: Record<string, unknown>) => emit('error', msg, f),
};

export async function flushLogs(): Promise<void> {
  if (!OPS_URL || buffer.length === 0) return;
  const batch = buffer;
  buffer = [];
  if (dropped) {
    batch.push({ ts: new Date().toISOString(), level: 'warn', service: SERVICE, instance: INSTANCE, msg: 'log buffer overflow', code: 'LOGS_DROPPED', dropped });
    dropped = 0;
  }
  try {
    await fetch(`${OPS_URL}/internal/logs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-internal-token': INTERNAL_TOKEN },
      body: JSON.stringify({ logs: batch }),
      signal: AbortSignal.timeout(3000),
    });
  } catch {
    /* stdout already has the lines */
  }
}
if (OPS_URL) setInterval(() => void flushLogs(), 500).unref();
