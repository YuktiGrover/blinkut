export class AppError extends Error {
  status: number;
  code: string;
  retryAfter?: number;
  extra?: Record<string, unknown>;
  constructor(status: number, code: string, message: string, opts: { retryAfter?: number; extra?: Record<string, unknown> } = {}) {
    super(message);
    this.status = status;
    this.code = code;
    this.retryAfter = opts.retryAfter;
    this.extra = opts.extra;
  }
}

/** Client may retry: 429 with Retry-After (seconds). */
export const overloaded = (code: string, message: string, retryAfter = 1, extra?: Record<string, unknown>) =>
  new AppError(429, code, message, { retryAfter, extra });
