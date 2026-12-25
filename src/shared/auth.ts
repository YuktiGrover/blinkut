import { createHmac, timingSafeEqual } from 'node:crypto';
import { AppError } from './errors.ts';

/** Minimal HS256 JWT. The algorithm is pinned: the token's own header is never trusted. */
const HEADER = Buffer.from('{"alg":"HS256","typ":"JWT"}').toString('base64url');
const mac = (secret: string, data: string) => createHmac('sha256', secret).update(data).digest();

export function signToken(secret: string, userId: string, ttlSeconds = 86_400): string {
  const iat = Math.floor(Date.now() / 1000);
  const body = `${HEADER}.${Buffer.from(JSON.stringify({ sub: userId, iat, exp: iat + ttlSeconds })).toString('base64url')}`;
  return `${body}.${mac(secret, body).toString('base64url')}`;
}

export function verifyToken(secret: string, token: string): string | null {
  const parts = token.split('.');
  if (parts.length !== 3 || parts[0] !== HEADER) return null;
  const given = Buffer.from(parts[2]!, 'base64url');
  const want = mac(secret, `${parts[0]}.${parts[1]}`);
  if (given.length !== want.length || !timingSafeEqual(given, want)) return null;
  try {
    const c = JSON.parse(Buffer.from(parts[1]!, 'base64url').toString()) as { sub?: unknown; exp?: unknown };
    if (typeof c.sub !== 'string' || typeof c.exp !== 'number' || c.exp < Date.now() / 1000) return null;
    return c.sub;
  } catch {
    return null;
  }
}

export function requireUser(secret: string, authorization: string | undefined): string {
  const m = /^Bearer (.+)$/i.exec(authorization ?? '');
  const user = m ? verifyToken(secret, m[1]!) : null;
  if (!user) throw new AppError(401, 'UNAUTHENTICATED', 'a valid Bearer token is required');
  return user;
}

export function safeEqual(a: string, b: string): boolean {
  const x = createHmac('sha256', 'cmp').update(a).digest();
  const y = createHmac('sha256', 'cmp').update(b).digest();
  return timingSafeEqual(x, y);
}
