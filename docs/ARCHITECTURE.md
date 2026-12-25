# How it works

## Services

| Service | Owns | Talks to |
|---|---|---|
| edge (nginx) | Routing, correlation ids, connection handling | gateway, catalog, ops |
| gateway ×3 | Auth, rate limits, waiting room, backpressure. No durable state | inventory, checkout (HTTP), Redis |
| inventory ×2 | Stock and reservations, the source of truth | Postgres, Redpanda |
| checkout ×2 | Orders, the saga, webhooks, refunds | Postgres, Redpanda, inventory and provider (HTTP) |
| catalog ×2 | Read model and sales velocity. Fed only by events | Postgres, Redis, Redpanda |
| provider | Mock payments: delayed, signed, sometimes failing, lost or duplicated webhooks | Redis, webhook URL |
| notifier | One notification per order outcome | Postgres, Redpanda |
| ops | Log store, dashboard, copilot, MCP | Postgres, Prometheus |

Each service has its own database. They share one Postgres server here to fit on one machine.

## An order, step by step

```
reserve    gateway ─► inventory      available−1, reserved+1, row + events in one transaction    [TTL 120 s]
checkout   checkout ─► inventory     hold: extend the reservation while payment runs             [TTL 180 s]
           checkout                  order PENDING_PAYMENT + idempotency key + OrderCreated in one transaction
charge     checkout ─► provider      idempotency key = order:attempt
webhook    provider ─► checkout      PENDING_PAYMENT → PAID + OrderPaid
confirm    OrderPaid ─► inventory    reserved−1, sold+1 + ReservationConfirmed
           ─► checkout               PAID → CONFIRMED + OrderConfirmed ─► notifier
```

What can go wrong, and what happens:

| Failure | Outcome |
|---|---|
| Card declined | CANCELLED, OrderCancelled releases the stock |
| Transient payment failure | Up to 3 attempts, each with its own charge key |
| Webhook lost | After 8 s checkout asks the provider directly |
| No result in 30 s | CANCELLED, stock released |
| Money arrives after that | REFUND_PENDING, then REFUNDED. Never resurrected, the unit may be sold |
| Reservation gone when payment lands | Inventory answers ReservationConfirmRejected, order is refunded |
| Checkout crashes at any point | Timers are rows with a lease; the other replica picks them up |
| Crash after hold, before the order exists | Nothing to clean up, the TTL returns the stock |

## Why it cannot oversell

1. Every change to a product's counters happens under that row's lock in Postgres. There is no second counter in Redis to drift.
2. `CHECK (available >= 0)` and `CHECK (available + reserved + sold = total)` make a bad state impossible to commit, even with a bug above.
3. `/api/eval/audit` recounts the reservations and compares. The load test fails unless it matches.

A single hot row is slow if each request takes its own lock and disk flush. So callers for the same product queue in
memory and one transaction serves everyone waiting (up to 500). The gateway sends a product to a fixed replica to make
batches bigger. Correctness does not depend on that: two replicas would simply take turns on the lock.

## Consistency model

- **Stock and reservations:** strongly consistent, serialised per store and product.
- **Orders:** strongly consistent per order. Across inventory and checkout, eventual, driven by events.
- **Catalog:** eventual, normally well under a second behind; the dashboard shows the delay. It may say "1 left" when none is. Reserving is what decides.
- **Durability:** reservations, orders and payment results wait for disk. Saga leases, outbox marks, holds, the read model and logs do not, because losing the last moment of those in a crash only repeats an idempotent step, rebuilds derived data, or (for a hold) ends in a refund.

## Events

JSON Schemas are in `contracts/events` and are checked when an event is written and again when it is read. All share an
envelope: `event_id, type, version, occurred_at, correlation_id, producer, key, data`.

| Topic | Key | Events | Read by |
|---|---|---|---|
| `inventory.stock.v1` (compacted) | store:product | StockChanged | catalog |
| `inventory.reservations.v1` | store:product | ReservationCreated, Confirmed, ConfirmRejected, Released, Expired | checkout, catalog |
| `orders.events.v1` | order id | OrderCreated, Paid, Confirmed, Cancelled, Refunded | inventory, notifier |
| `<topic>.dlq` | original key | Events that failed validation or three handling attempts | `scripts/dlq.ts` |

**Outbox.** Events are inserted in the same transaction as the change. One relay per database, held by an advisory lock,
publishes them in id order. Two relays would interleave and break ordering.

**Consumers** are at-least-once and idempotent: stock by version number, reservations and orders by compare-and-set on
state, sales by an event id stored with the increment, notifications by a unique key.

- If a dependency is down, the consumer retries forever and the log is the buffer.
- If the message is bad, it is isolated, tried three times, and dead-lettered so the rest can continue.

**Replay.** StockChanged is a full snapshot and the topic is compacted, so replay is bounded by the number of products.
Rebuilding marks rows stale instead of deleting them, so the catalog keeps answering while it runs.

## Surviving the spike

In the order a reserve meets them:

1. **Sold-out memory (250 ms, gateway).** Most of a flash crowd arrives after the stock is gone and is answered without touching inventory.
2. **Per-user token bucket.** 20/s, burst 100. Generous for evaluation; a real drop would use far less.
3. **Waiting room, per product.** Everyone takes a ticket, admitted at 1,500/s after a burst of 3,000. The ticket belongs to the user, so a plain retry keeps the place and hammering does not improve it. It needs no flash flag: any product becomes one when demand passes the rate.
4. **Adaptive limit.** Reserves in flight shrink when inventory or checkout slows down. This keeps the promise that someone holding a reservation can pay.
5. **Bulkheads and breakers** per dependency, so a stuck inventory cannot hold every connection.

The catalog is served from memory (150 ms), then Redis, then Postgres, with one load per store at a time and the last good
copy if all fail. Cache writes are compare-and-set on a revision, so a slow reader cannot put back an old value. It never
calls inventory.

## Known limits

- Postgres, Redis and Redpanda are single nodes here. Losing one stops part of the system until it returns; the chaos test covers application crashes, not storage failover.
- Redpanda runs in development mode locally, which skips fsync. The outbox keeps published rows for an hour, but there is no tool yet to republish them after a broker data loss.
- If inventory is down longer than a hold (180 s), orders already paid are refunded instead of confirmed.
- Service-to-service auth is one shared token. mTLS or per-service credentials would be the next step.
- The mock provider keeps its state in the same Redis as the limits and cache.
