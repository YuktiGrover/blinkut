import { str } from '../shared/env.ts';

const PROM = str('PROMETHEUS_URL', 'http://localhost:9090');
export interface Series {
  name: string;
  points: [number, number][]; // unix seconds, value
}

export async function range(query: string, from: Date, to: Date, step = 10): Promise<Series[]> {
  const q = new URLSearchParams({ query, start: String(from.getTime() / 1000), end: String(to.getTime() / 1000), step: String(step) });
  const res = await fetch(`${PROM}/api/v1/query_range`, { method: 'POST', body: q, signal: AbortSignal.timeout(8000) });
  const body = (await res.json()) as { status: string; error?: string; data?: { result: { metric: Record<string, string>; values: [number, string][] }[] } };
  if (body.status !== 'success') throw new Error(`prometheus: ${body.error}`);
  return body.data!.result.map((r) => ({
    name: Object.entries(r.metric).filter(([k]) => k !== '__name__').map(([, v]) => v).join(' ') || 'total',
    points: r.values.map(([t, v]) => [t, Number(v)] as [number, number]).filter(([, v]) => Number.isFinite(v)),
  }));
}
