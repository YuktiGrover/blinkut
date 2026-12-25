export function str(name: string, fallback?: string): string {
  const v = process.env[name];
  if (v !== undefined && v !== '') return v;
  if (fallback === undefined) throw new Error(`missing required env ${name}`);
  return fallback;
}

export function int(name: string, fallback: number): number {
  const v = process.env[name];
  if (v === undefined || v === '') return fallback;
  const n = Number(v);
  if (!Number.isFinite(n)) throw new Error(`env ${name} must be a number, got "${v}"`);
  return n;
}

export function bool(name: string, fallback = false): boolean {
  const v = process.env[name];
  return v === undefined || v === '' ? fallback : v === 'true' || v === '1';
}

export const SERVICE = str('SERVICE', 'dev');
export const INSTANCE = str('HOSTNAME', 'local');
