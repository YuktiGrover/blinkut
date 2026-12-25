import { pool, relaxedPool } from '../shared/db.ts';
import type { LogRecord } from '../shared/log.ts';

export const DDL = `
CREATE TABLE IF NOT EXISTS logs (
  id bigserial PRIMARY KEY, ts timestamptz NOT NULL, level text NOT NULL, service text NOT NULL, instance text,
  correlation_id text, order_id text, code text, msg text NOT NULL, fields jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS logs_ts ON logs USING brin (ts);
CREATE INDEX IF NOT EXISTS logs_problem ON logs (ts) WHERE level IN ('warn', 'error');
CREATE INDEX IF NOT EXISTS logs_cid ON logs (correlation_id);
CREATE INDEX IF NOT EXISTS logs_order ON logs (order_id) WHERE order_id IS NOT NULL;
`;

export async function ingest(logs: LogRecord[]): Promise<void> {
  if (!logs.length) return;
  const rows = logs.map(({ ts, level, service, instance, correlation_id, order_id, code, msg, ...fields }) => ({
    ts, level, service, instance, correlation_id, order_id, code, msg, fields,
  }));
  await relaxedPool.query(
    `INSERT INTO logs (ts, level, service, instance, correlation_id, order_id, code, msg, fields)
     SELECT ts, level, service, instance, correlation_id, order_id, code, msg, fields
     FROM jsonb_to_recordset($1::jsonb) AS t(ts timestamptz, level text, service text, instance text, correlation_id text, order_id text, code text, msg text, fields jsonb)`,
    [JSON.stringify(rows).replaceAll('\\u0000', '')],
  );
}

const COLS = 'ts, level, service, instance, correlation_id, order_id, code, msg, fields';

export async function trace(id: string, limit = 200) {
  // Accepts a correlation id or an order id, and widens an order id to its whole request.
  const { rows } = await pool.query(
    `SELECT ${COLS} FROM logs WHERE correlation_id = $1 OR order_id = $1
       OR correlation_id IN (SELECT DISTINCT correlation_id FROM logs WHERE order_id = $1 AND correlation_id IS NOT NULL LIMIT 5) ORDER BY ts, id LIMIT $2`,
    [id, limit],
  );
  return rows;
}

export async function search(o: { from: Date; to: Date; service?: string; level?: string; code?: string; text?: string; limit?: number }) {
  const { rows } = await pool.query(
    `SELECT ${COLS} FROM logs WHERE ts BETWEEN $1 AND $2 AND ($3::text IS NULL OR service = $3) AND ($4::text IS NULL OR level = $4)
       AND ($5::text IS NULL OR code = $5) AND ($6::text IS NULL OR msg ILIKE '%' || $6 || '%' OR fields::text ILIKE '%' || $6 || '%') ORDER BY ts DESC LIMIT $7`,
    [o.from, o.to, o.service ?? null, o.level ?? null, o.code ?? null, o.text ?? null, Math.min(o.limit ?? 50, 200)],
  );
  return rows;
}

export interface LogGroup {
  service: string;
  code: string;
  msg: string;
  count: number;
  baseline: number;
  first_seen: Date;
  sample_correlation_id: string | null;
  sample_detail: string | null;
}

/** Problem logs in the window, with how many the baseline would predict for the same duration. */
export async function groups(from: Date, to: Date, baseFrom: Date, baseTo: Date): Promise<LogGroup[]> {
  const scale = (to.getTime() - from.getTime()) / Math.max(1, baseTo.getTime() - baseFrom.getTime());
  const { rows } = await pool.query(
    `SELECT service, coalesce(code, '-') AS code, msg, count(*) FILTER (WHERE ts >= $1) AS count,
       round(count(*) FILTER (WHERE ts < $4) * $5::numeric, 1)::float8 AS baseline, min(ts) FILTER (WHERE ts >= $1) AS first_seen,
       (array_agg(correlation_id) FILTER (WHERE ts >= $1 AND correlation_id IS NOT NULL))[1] AS sample_correlation_id,
       (array_agg(coalesce(fields->>'detail', fields->>'error', fields->>'reason', fields->>'target')) FILTER (WHERE ts >= $1))[1] AS sample_detail
     FROM logs WHERE level IN ('warn', 'error') AND (ts BETWEEN $1 AND $2 OR ts BETWEEN $3 AND $4)
     GROUP BY 1, 2, 3 HAVING count(*) FILTER (WHERE ts >= $1) > 0 ORDER BY 4 DESC LIMIT 25`,
    [from, to, baseFrom, baseTo, scale],
  );
  return rows;
}

export const prune = () => pool.query(`DELETE FROM logs WHERE ts < now() - interval '48 hours'`);
