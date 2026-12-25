/**
 * Adaptive cap on reserves in flight (additive increase, multiplicative decrease).
 *
 * A fixed cap is either too low for a short burst or too high for sustained overload. This one watches
 * how long inventory AND checkout take. When either is slow the cap shrinks, so excess demand gets a
 * quick 429 instead of joining a queue, and shoppers who already hold a reservation can finish paying.
 */
export class AdaptiveLimiter {
  limit: number;
  inflight = 0;
  private samples = new Map<string, number[]>();
  private opts: { min: number; max: number; targets: Record<string, number> };

  /** targets: median latency in ms, per dependency, above which we back off. */
  constructor(opts: { min: number; max: number; targets: Record<string, number> }) {
    this.opts = opts;
    this.limit = opts.max;
  }

  tryAcquire(): boolean {
    if (this.inflight >= this.limit) return false;
    this.inflight++;
    return true;
  }
  release(): void {
    this.inflight--;
  }
  observe(dependency: string, ms: number): void {
    const s = this.samples.get(dependency);
    if (!s) this.samples.set(dependency, [ms]);
    else if (s.length < 1000) s.push(ms);
  }
  /** Call on a fixed interval. A handful of samples is noise, not a trend. */
  adjust(): void {
    let slow = false;
    for (const [dep, s] of this.samples) {
      if (s.length < 5) continue;
      s.sort((a, b) => a - b);
      if (s[s.length >> 1]! > (this.opts.targets[dep] ?? Infinity)) slow = true;
    }
    this.samples.clear();
    this.limit = slow ? Math.max(this.opts.min, Math.floor(this.limit * 0.7)) : Math.min(this.opts.max, this.limit + Math.max(5, Math.ceil(this.limit * 0.1)));
  }
}
