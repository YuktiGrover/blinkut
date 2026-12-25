/**
 * Group commit per key. Callers for the same store and product queue up while one transaction
 * runs; the next transaction takes everyone who arrived meanwhile. A hot row then costs one lock
 * and one fsync per batch instead of per request, and the database stays the only stock counter.
 */
export interface Pending<Op, Res> {
  op: Op;
  resolve: (r: Res) => void;
  reject: (e: unknown) => void;
}

export class QueueFull extends Error {}

export class KeyedBatcher<Op, Res> {
  private queues = new Map<string, Pending<Op, Res>[]>();
  private process: (key: string, ops: Op[]) => Promise<(Res | Error)[]>;
  private maxBatch: number;
  private maxQueue: number;
  depth = 0;

  constructor(process: (key: string, ops: Op[]) => Promise<(Res | Error)[]>, opts: { maxBatch?: number; maxQueue?: number } = {}) {
    this.process = process;
    this.maxBatch = opts.maxBatch ?? 500;
    this.maxQueue = opts.maxQueue ?? 4000;
  }

  submit(key: string, op: Op, force = false): Promise<Res> {
    let q = this.queues.get(key);
    // Settlements pass force: work already paid for is never shed.
    if (q && !force && q.length >= this.maxQueue) return Promise.reject(new QueueFull());
    return new Promise<Res>((resolve, reject) => {
      const item = { op, resolve, reject };
      this.depth++;
      if (q) {
        q.push(item);
        return;
      }
      q = [item];
      this.queues.set(key, q);
      setImmediate(() => void this.drain(key, q!));
    });
  }

  private async drain(key: string, q: Pending<Op, Res>[]): Promise<void> {
    while (q.length) {
      const batch = q.splice(0, this.maxBatch);
      try {
        const results = await this.process(key, batch.map((b) => b.op));
        batch.forEach((b, i) => {
          const r = results[i]!;
          if (r instanceof Error) b.reject(r);
          else b.resolve(r);
        });
      } catch (err) {
        for (const b of batch) b.reject(err);
      }
      this.depth -= batch.length;
    }
    this.queues.delete(key);
  }
}
