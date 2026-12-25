# Walkthrough answers

## What is your consistency model?

Strong where money and stock are decided, eventual where they are displayed. One product at one store is serialised by a
row lock in Postgres. One order is serialised by its own row. Between the two services there is no distributed
transaction: each commits locally with an outbox event, and the saga either completes or compensates. The catalog can be
briefly wrong, and the reserve call is what corrects it.

## What was the hardest race?

**Payment succeeding while the reservation expires.** The provider says "paid" at the same moment the TTL sweeper returns
the unit to stock and someone else buys it. A check followed by an act in either service loses this race.

The fix is that neither service decides alone. Checkout only records PAID and asks. Inventory confirms or expires under the
same row lock, so exactly one happens. If expiry won, inventory answers ReservationConfirmRejected and checkout refunds.
There is a test that fires both at 20 orders at once and checks that every one ends confirmed or refunded, and that the
stock adds up.

Two smaller ones worth knowing:

- **Outbox ids are not commit order.** A slow transaction can take id 5 and commit after id 6 is published. A relay that remembers "last id seen" skips 5 forever. Ours selects unpublished rows instead.
- **A late failure for attempt 1 arriving during attempt 2.** Deduplicating by webhook id would let it cancel a payment that is about to succeed. We deduplicate by payment and outcome, and ignore failures for a payment that is not the current one.

## Why Redpanda?

- **Order per key.** Stock updates for one product must arrive in order. Partitions give that directly; SQS and RabbitMQ need extra work.
- **Replay.** Rebuilding the read model means reading history again. A queue deletes what it delivers.
- **Compaction.** Keeping the latest snapshot per product makes a rebuild small and permanent.
- **Kafka's protocol without the operational weight.** One binary, and we can move to managed Kafka without code changes.

Redis Streams was the close alternative. We already run Redis, but it would put the event history in memory, in the same
process as the cache.

## What breaks first at 10x?

1. **Postgres commits**, seen while load testing. Every order needs several, and all services share one server's log. Batching the checkout path took errors from about 11% to 0.1% in consecutive overload runs on one (noisy) laptop. Next: give inventory and checkout their own servers, then split inventory by store. Nothing joins across stores, so that split is clean.
2. **One relay per database.** It publishes in id order from one connection. After splitting by store there is one per shard.
3. **One very hot product.** Its batches run one after another, so the ceiling is batch size divided by commit time. If that is not enough, split the stock into several rows per product and reserve from any of them.
4. **Redis**, a single thread doing one script per reserve. Keys already carry a hash tag per product. The per-user key would move to its own call to run on a cluster.

The gateway and catalog scale by adding replicas.

## What did testing change?

- The first burst after a restart returned 504s. nginx gave up connecting after 1 s, and the HTTP client did one DNS lookup per waiting request.
- Under overload, a fixed in-flight cap let reserves in faster than checkout could finish them: orders took 25 s and thousands timed out. The adaptive limit brought that to about 4 s with almost none lost.
- The webhook parser read "unsuccessful" as success because it matched part of the word. It now accepts exact words only.
- The copilot blamed the wrong service when two incidents were close together. Its baseline was an average, which the earlier incident had raised, and it treated a missing error series as unknown instead of zero.
