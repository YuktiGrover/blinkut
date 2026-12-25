import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';
import { ask, parseWindow } from './analyst.ts';
import { search, trace } from './logs.ts';
import { range } from './prom.ts';

const text = (v: unknown) => ({ content: [{ type: 'text' as const, text: typeof v === 'string' ? v : JSON.stringify(v, null, 1) }] });

/** Read-only tools over the same metrics and logs the dashboard uses. */
export function buildMcp(audit: () => Promise<unknown>): McpServer {
  const s = new McpServer({ name: 'blinkut-ops', version: '1.0.0' });
  const readOnly = { readOnlyHint: true };
  s.registerTool('explain_incident', {
    description: 'Answers questions such as "why did checkout errors spike at 20:03?". Compares the window with the 15 minutes before it across metrics and logs, and returns ranked causes with evidence. Start here.',
    inputSchema: { question: z.string().describe('The question, including a time ("at 20:03", "last 15 minutes")') }, annotations: readOnly,
  }, async ({ question }) => {
    const r = await ask(question);
    return text(`${r.answer}\n\n--- evidence ---\n${JSON.stringify(r.evidence, null, 1)}`);
  });
  s.registerTool('query_metrics', {
    description: 'Runs a PromQL range query. Useful metrics: http_request_duration_seconds{service,route,status}, upstream_request_duration_seconds{service,target,outcome}, inventory_batch_seconds, orders_total{status,reason}, outbox_oldest_age_seconds, consumer_lag_messages.',
    inputSchema: { promql: z.string(), when: z.string().default('last 10 minutes'), step_seconds: z.number().int().min(5).max(300).default(15) }, annotations: readOnly,
  }, async ({ promql, when, step_seconds }) => {
    const w = parseWindow(when);
    return text(await range(promql, w.from, w.to, step_seconds));
  });
  s.registerTool('search_logs', {
    description: 'Searches structured logs from every service, newest first.',
    inputSchema: { when: z.string().default('last 10 minutes'), service: z.string().optional(), level: z.enum(['info', 'warn', 'error']).optional(), code: z.string().optional(), text: z.string().optional(), limit: z.number().int().min(1).max(200).default(50) }, annotations: readOnly,
  }, async ({ when, ...q }) => text(await search({ ...parseWindow(when), ...q })));
  s.registerTool('trace_request', {
    description: 'Every log line for one request across all services, in order. Takes a correlation id or an order id.',
    inputSchema: { id: z.string() }, annotations: readOnly,
  }, async ({ id }) => text(await trace(id)));
  s.registerTool('audit_stock', { description: 'Compares stock counters with the reservation ledger for the whole database and reports units oversold.', inputSchema: {}, annotations: readOnly }, async () => text(await audit()));
  return s;
}
