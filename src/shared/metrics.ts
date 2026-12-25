import client from 'prom-client';
import { SERVICE } from './env.ts';

export const registry = new client.Registry();
registry.setDefaultLabels({ service: SERVICE });
client.collectDefaultMetrics({ register: registry });

const registers = [registry];
export const counter = (name: string, help: string, labelNames: string[] = []) =>
  new client.Counter({ name, help, labelNames, registers });
export const gauge = (name: string, help: string, labelNames: string[] = []) =>
  new client.Gauge({ name, help, labelNames, registers });
export const histogram = (name: string, help: string, labelNames: string[], buckets: number[]) =>
  new client.Histogram({ name, help, labelNames, buckets, registers });

const LATENCY = [0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];

/** RED: rate + errors come from the _count by status, duration from the buckets. */
export const httpDuration = histogram('http_request_duration_seconds', 'HTTP server latency', ['method', 'route', 'status'], LATENCY);
export const upstreamDuration = histogram('upstream_request_duration_seconds', 'Outbound call latency', ['target', 'outcome'], LATENCY);
export const breakerOpen = gauge('circuit_breaker_open', '1 while the breaker to a target is open', ['target']);
export const outboxPending = gauge('outbox_pending', 'Rows waiting for the relay');
export const outboxOldest = gauge('outbox_oldest_age_seconds', 'Age of the oldest unpublished outbox row');
export const outboxPublished = counter('outbox_published_total', 'Events published by the relay', ['topic']);
export const consumerEvents = counter('consumer_events_total', 'Events handled', ['group', 'topic', 'outcome']);
export const consumerLag = gauge('consumer_lag_messages', 'Messages behind the high watermark', ['group', 'topic', 'partition']);
export const eventDelay = histogram('event_delivery_delay_seconds', 'occurred_at to handled', ['group'], [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60]);
