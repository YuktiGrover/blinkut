import { createHmac, timingSafeEqual } from 'node:crypto';

/** X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")> */
const digest = (secret: string, t: string, raw: Buffer | string) =>
  createHmac('sha256', secret).update(`${t}.`).update(raw).digest();

export function signWebhook(secret: string, raw: Buffer | string, t = Math.floor(Date.now() / 1000)): string {
  return `t=${t},v1=${digest(secret, String(t), raw).toString('hex')}`;
}

export function verifyWebhook(
  secret: string,
  header: string | undefined,
  raw: Buffer | string,
  toleranceSeconds = 300,
  now = Date.now() / 1000,
): 'ok' | 'missing' | 'malformed' | 'stale' | 'mismatch' {
  if (!header) return 'missing';
  let t = '';
  const candidates: string[] = [];
  for (const part of header.split(',')) {
    const i = part.indexOf('=');
    const k = part.slice(0, i).trim();
    const v = part.slice(i + 1).trim();
    if (k === 't') t = v;
    else if (k === 'v1') candidates.push(v);
  }
  if (!/^\d{1,12}$/.test(t) || candidates.length === 0) return 'malformed';
  // The MAC is checked before the age so a forged timestamp learns nothing.
  const want = digest(secret, t, raw);
  const ok = candidates.some((c) => /^[0-9a-f]{64}$/i.test(c) && timingSafeEqual(Buffer.from(c, 'hex'), want));
  if (!ok) return 'mismatch';
  return Math.abs(now - Number(t)) > toleranceSeconds ? 'stale' : 'ok';
}
