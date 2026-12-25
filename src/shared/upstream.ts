import { resolve4 } from 'node:dns/promises';
import { createHash } from 'node:crypto';
import { Pool } from 'undici';
import { correlationId } from './context.ts';
import { AppError, overloaded } from './errors.ts';
import { INTERNAL_TOKEN } from './http.ts';
import { log } from './log.ts';
import { breakerOpen, upstreamDuration } from './metrics.ts';

export interface UpstreamResponse {
  status: number;
  headers: Record<string, string | string[] | undefined>;
  body: Buffer;
  json: <T = any>() => T;
}

/** Opens after sustained failures, then lets one probe through per cool-down. */
export class Breaker {
  private failures = 0;
  private successes = 0;
  private windowStart = 0;
  private openUntil = 0;
  private probing = false;
  private minCalls: number;
  private coolDownMs: number;
  constructor(minCalls = 20, coolDownMs = 2000) {
    this.minCalls = minCalls;
    this.coolDownMs = coolDownMs;
  }
  get open(): boolean {
    return this.openUntil > 0;
  }
  allow(now = Date.now()): boolean {
    if (this.openUntil === 0) return true;
    if (now < this.openUntil || this.probing) return false;
    this.probing = true;
    return true;
  }
  record(ok: boolean, now = Date.now()): void {
    if (this.openUntil > 0) {
      if (!this.probing) return; // straggler that started before we opened
      this.probing = false;
      this.openUntil = ok ? 0 : now + this.coolDownMs;
      this.failures = this.successes = 0;
      this.windowStart = now;
      return;
    }
    if (now - this.windowStart > 5000) {
      this.failures = this.successes = 0;
      this.windowStart = now;
    }
    if (ok) this.successes++;
    else this.failures++;
    if (this.failures + this.successes >= this.minCalls && this.failures > this.successes) this.openUntil = now + this.coolDownMs;
  }
}

/**
 * HTTP client for one downstream service: a bulkhead (max in-flight), a timeout, a breaker,
 * and DNS-based balancing across replicas. `affinity` pins a key to one replica so that
 * inventory batches a hot product in one process; correctness never depends on it.
 */
export class Upstream {
  private pools = new Map<string, Pool>();
  private ips: string[] = [];
  private refreshing: Promise<void> | undefined;
  private next = 0;
  private inflight = 0;
  private breaker = new Breaker();
  private wasOpen = false;
  private name: string;
  private host: string;
  private port: string;
  private opts: { timeoutMs: number; maxInflight: number; connections: number };

  constructor(name: string, url: string, opts: { timeoutMs: number; maxInflight: number; connections?: number }) {
    const u = new URL(url);
    this.name = name;
    this.host = u.hostname;
    this.port = u.port || '80';
    this.opts = { connections: 128, ...opts };
    breakerOpen.set({ target: name }, 0);
    void this.refresh();
    setInterval(() => void this.refresh(), 2000).unref();
  }

  /** Shared: a cold burst must not become one DNS query per request. */
  private refresh(): Promise<void> {
    return (this.refreshing ??= this.resolve().finally(() => (this.refreshing = undefined)));
  }
  private async resolve(): Promise<void> {
    try {
      const ips = /^[\d.]+$|^localhost$/.test(this.host) ? [this.host] : (await resolve4(this.host)).sort();
      this.ips = ips;
      for (const ip of ips)
        if (!this.pools.has(ip)) this.pools.set(ip, new Pool(`http://${ip}:${this.port}`, { connections: this.opts.connections, connectTimeout: 1000 }));
      for (const [ip, pool] of this.pools)
        if (!ips.includes(ip)) {
          this.pools.delete(ip);
          void pool.close().catch(() => {});
        }
    } catch {
      /* keep the last known replicas */
    }
  }

  async request(
    method: 'GET' | 'POST' | 'DELETE',
    path: string,
    o: { body?: unknown; raw?: Buffer; headers?: Record<string, string>; affinity?: string; timeoutMs?: number } = {},
  ): Promise<UpstreamResponse> {
    if (this.inflight >= this.opts.maxInflight) {
      upstreamDuration.observe({ target: this.name, outcome: 'shed' }, 0);
      throw overloaded('OVERLOADED', `${this.name} is at capacity, retry shortly`);
    }
    if (!this.breaker.allow()) {
      upstreamDuration.observe({ target: this.name, outcome: 'breaker_open' }, 0);
      throw new AppError(503, 'UPSTREAM_UNAVAILABLE', `${this.name} is unavailable, retry shortly`, { retryAfter: 2 });
    }
    if (this.ips.length === 0) await this.refresh();
    this.inflight++;
    const started = performance.now();
    let outcome = 'ok';
    let healthy = true;
    try {
      return await this.send(method, path, o);
    } catch (err) {
      healthy = false;
      const code = (err as { code?: string }).code ?? '';
      outcome = (err as Error).name === 'TimeoutError' || code.includes('TIMEOUT') ? 'timeout' : 'network';
      log.warn('upstream call failed', { target: this.name, path: path.split('?')[0], outcome, code: `UPSTREAM_${outcome.toUpperCase()}`, detail: (err as Error).message });
      throw new AppError(503, outcome === 'timeout' ? 'UPSTREAM_TIMEOUT' : 'UPSTREAM_UNAVAILABLE', `${this.name} did not answer, retry shortly`, { retryAfter: 2 });
    } finally {
      this.inflight--;
      this.breaker.record(healthy);
      if (this.breaker.open !== this.wasOpen) {
        this.wasOpen = this.breaker.open;
        breakerOpen.set({ target: this.name }, this.wasOpen ? 1 : 0);
        log.warn(this.wasOpen ? 'circuit breaker opened' : 'circuit breaker closed', { target: this.name, code: this.wasOpen ? 'BREAKER_OPEN' : 'BREAKER_CLOSED' });
      }
      upstreamDuration.observe({ target: this.name, outcome }, (performance.now() - started) / 1000);
    }
  }

  private async send(method: 'GET' | 'POST' | 'DELETE', path: string, o: Parameters<Upstream['request']>[2] & {}): Promise<UpstreamResponse> {
    const n = this.ips.length;
    if (n === 0) throw new Error(`no address for ${this.host}`);
    const first = o.affinity ? createHash('md5').update(o.affinity).digest().readUInt32BE(0) % n : this.next++ % n;
    const headers: Record<string, string> = { 'x-internal-token': INTERNAL_TOKEN, 'x-correlation-id': correlationId() ?? '', ...o.headers };
    const body = o.raw ?? (o.body === undefined ? undefined : JSON.stringify(o.body));
    if (body !== undefined) headers['content-type'] ??= 'application/json';
    const ips = this.ips;
    for (let i = 0; ; i++) {
      const pool = this.pools.get(ips[(first + i) % n]!);
      try {
        if (!pool) throw Object.assign(new Error('replica gone'), { code: 'ECONNREFUSED' });
        const res = await pool.request({ method, path, headers, body, signal: AbortSignal.timeout(o.timeoutMs ?? this.opts.timeoutMs) });
        const buf = Buffer.from(await res.body.arrayBuffer());
        return { status: res.statusCode, headers: res.headers, body: buf, json: () => JSON.parse(buf.toString()) };
      } catch (err) {
        // Only a connection that never opened is safe to retry blindly.
        const code = (err as { code?: string }).code ?? '';
        if (i + 1 >= n || !['ECONNREFUSED', 'EHOSTUNREACH', 'UND_ERR_CONNECT_TIMEOUT'].includes(code)) throw err;
      }
    }
  }
}
