import Fastify, { type FastifyInstance, type FastifyRequest } from 'fastify';
import { cleanCorrelationId, correlationId, enterCorrelation } from './context.ts';
import { AppError } from './errors.ts';
import { int, str } from './env.ts';
import { flushLogs, log } from './log.ts';
import { httpDuration, registry } from './metrics.ts';
import { safeEqual } from './auth.ts';

declare module 'fastify' {
  interface FastifyRequest {
    rawBody?: Buffer;
    correlationId?: string;
  }
}

export const INTERNAL_TOKEN = str('INTERNAL_TOKEN', 'dev-internal-token');

export function createApp(opts: { ready?: () => Promise<unknown> } = {}): FastifyInstance {
  const app = Fastify({ logger: false, bodyLimit: 8 * 1024 * 1024, trustProxy: true, keepAliveTimeout: 75_000 });

  // Keep the exact bytes: webhook signatures are computed over the raw body.
  app.removeContentTypeParser('application/json');
  app.addContentTypeParser('application/json', { parseAs: 'buffer' }, (req, body, done) => {
    req.rawBody = body as Buffer;
    if (body.length === 0) return done(null, {});
    try {
      done(null, JSON.parse(body.toString()));
    } catch {
      done(new AppError(400, 'INVALID_JSON', 'request body is not valid JSON'));
    }
  });

  app.addHook('onRequest', (req, reply, done) => {
    const id = cleanCorrelationId(req.headers['x-correlation-id']);
    req.correlationId = id;
    enterCorrelation(id);
    reply.header('x-correlation-id', id);
    done();
  });
  // Body parsing resumes on the socket's async context, so re-enter ours before the handler.
  app.addHook('preValidation', (req, _reply, done) => {
    enterCorrelation(req.correlationId!);
    done();
  });

  app.addHook('onResponse', (req, reply, done) => {
    const route = req.routeOptions.url ?? 'unmatched';
    if (route !== '/metrics' && route !== '/healthz' && route !== '/readyz')
      httpDuration.observe({ method: req.method, route, status: String(reply.statusCode) }, reply.elapsedTime / 1000);
    done();
  });

  app.setErrorHandler((err: Error & { statusCode?: number; validation?: unknown; code?: string }, req, reply) => {
    const e =
      err instanceof AppError
        ? err
        : err.validation
          ? new AppError(400, 'VALIDATION_FAILED', err.message)
          : err.statusCode && err.statusCode < 500
            ? new AppError(err.statusCode, err.code ?? 'BAD_REQUEST', err.message)
            : null;
    if (!e || e.status >= 500)
      log.error('request failed', { err, route: req.routeOptions.url, status: e?.status ?? 500, code: e?.code ?? err.code ?? 'INTERNAL' });
    if (e?.retryAfter) reply.header('retry-after', String(Math.max(1, Math.ceil(e.retryAfter))));
    return reply.code(e?.status ?? 500).send({
      error: { code: e?.code ?? 'INTERNAL', message: e ? e.message : 'internal error', ...e?.extra },
      correlation_id: correlationId(),
    });
  });
  app.setNotFoundHandler((_req, reply) => reply.code(404).send({ error: { code: 'NOT_FOUND', message: 'no such route' } }));

  app.get('/healthz', async () => ({ ok: true }));
  app.get('/readyz', async (_req, reply) => {
    try {
      await opts.ready?.();
      return { ok: true };
    } catch (err) {
      return reply.code(503).send({ ok: false, error: String(err) });
    }
  });
  app.get('/metrics', async (_req, reply) => reply.type(registry.contentType).send(await registry.metrics()));

  // Everything under /internal needs the service credential, not a user token.
  app.addHook('onRequest', (req, _reply, done) => {
    if (!req.url.startsWith('/internal/')) return done();
    const t = req.headers['x-internal-token'];
    done(typeof t === 'string' && safeEqual(t, INTERNAL_TOKEN) ? undefined : new AppError(401, 'BAD_SERVICE_TOKEN', 'service token required'));
  });
  return app;
}

/** Identity asserted by the gateway; only trusted because /internal is token-guarded. */
export function internalUser(req: FastifyRequest): string {
  const u = req.headers['x-user-id'];
  if (typeof u !== 'string' || !u) throw new AppError(400, 'NO_USER', 'x-user-id missing');
  return u;
}

const closers: Array<() => Promise<unknown>> = [];
export const onShutdown = (fn: () => Promise<unknown>): void => void closers.push(fn);

export async function start(app: FastifyInstance): Promise<void> {
  const port = int('PORT', 8080);
  await app.listen({ port, host: '0.0.0.0', backlog: 4096 });
  log.info('listening', { port });
  let stopping = false;
  const stop = async (signal: string) => {
    if (stopping) return;
    stopping = true;
    log.info('shutting down', { signal });
    setTimeout(() => process.exit(1), 9000).unref();
    await app.close();
    for (const c of closers) await c().catch(() => {});
    await flushLogs();
    process.exit(0);
  };
  process.on('SIGTERM', () => void stop('SIGTERM'));
  process.on('SIGINT', () => void stop('SIGINT'));
}

process.on('unhandledRejection', (err) => log.error('unhandled rejection', { err }));
