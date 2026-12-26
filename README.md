# Blinkut: a flash-drop core that does not oversell

Ordering backend for 500 dark stores dropping 50,000 units of 20 hot products at 8 PM. It reserves stock,
takes payment through a saga, keeps a fast read model in step through events, and sheds load on purpose
when demand passes what it can finish.

```
            ┌────────── reads ──────────► catalog ×2 ── Redis ── Postgres (read model)
client ─► edge                               ▲
            └─► gateway ×3 ──► inventory ×2 ─┼─ outbox ─► Redpanda ─► catalog, checkout, notifier
                 auth, limits,    ▲  Postgres (truth)        ▲
                 waiting room     │ hold                     │ outbox
                     └────────► checkout ×2 (saga) ──────────┘
                                  │   ▲ signed webhooks
                                  ▼   │
                             payment provider (mock)          ops: logs, metrics, dashboard, copilot, MCP
```

## Run it

Needs Docker (8 GB of memory for it) and Node 24+ for the tests.

```sh
npm install
npm run up              # builds and starts everything on http://localhost:8080
npm test                # unit tests
npm run test:e2e        # 22 tests against the running stack
npm run chaos           # kills consumers mid-flow and checks nothing is lost
npm run load:smoke      # also load:sustained, load:hammer, load (the full drop)
npm run incident        # breaks a dependency, then asks the copilot what happened
```

Live: <https://34-100-174-190.sslip.io> (place an order or run a sell-out race from the home page).

Local dashboard: <http://localhost:8080/ops#token=dev-ops-token>. API contract: [contracts/openapi.yaml](contracts/openapi.yaml).
Event schemas: [contracts/events](contracts/events).

```sh
curl -s localhost:8080/api/eval/setup -H 'content-type: application/json' \
  -d '{"store_id":"s1","product_id":"p1","stock":100,"users":2}'
curl -s localhost:8080/api/cart/reserve -H "authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"store_id":"s1","product_id":"p1","qty":1}'
curl -s localhost:8080/api/checkout -H "authorization: Bearer $TOKEN" -H 'idempotency-key: k1' \
  -H 'content-type: application/json' -d '{"reservation_id":"..."}'
curl -s localhost:8080/api/orders/$ORDER_ID -H "authorization: Bearer $TOKEN"
curl -s localhost:8080/api/eval/audit      # oversold must be 0, inconsistent must be 0
```

## Load test results

k6, the full stack and everything else ran on **one laptop** (10-core Apple M5, on battery, 7.75 GB given to Docker).
k6 itself used one to three of those cores. Read these as a floor, and rerun on your own deployment with
`BASE_URL=https://your-host npm run load:sustained`.

| Profile | Requests/s | Reserve p95 | Checkout p95 | 5xx | Units sold | Oversold |
|---|---|---|---|---|---|---|
| [hammer](load/results/hammer.md): 3,000 reserves/s at **one** product, 2,000 units | 4,131 | 5 ms | 222 ms | 0% | 2,000 of 2,000 | **0** |
| [sustained](load/results/sustained.md): 500 reserves/s over 100 products, 10,000 units | 1,126 | 69 ms | 164 ms | 0% | 10,000 of 10,000 | **0** |
| [full](load/results/full.md): 3,000 reserves/s over 100 products, 50,000 units | 2,704 | **507 ms** | 1,015 ms | 0% | 22,705 of 50,000 | **0** |

The full profile **misses its own 500 ms reserve target** here and is not a pass. The laptop ran out of CPU at about
300 orders per second, k6 could not start most of the planned arrivals, and the drop did not sell through in the
time given. What it does show is overload behaviour: no 5xx, no oversell, every accepted order resolved, and the
excess told to wait.

## Where each requirement lives

| | What | Where |
|---|---|---|
| M1 | OpenAPI, event schemas enforced at runtime, user tokens, service token | `contracts/`, `src/shared/auth.ts`, `src/shared/events.ts` |
| M2 | Reserve, confirm, release, TTL. One locked transaction per batch, plus database constraints | `src/inventory/stock.ts`, `src/shared/batcher.ts` |
| M3 | Saga with compare-and-set states, retries, timeouts, reconciliation, refunds | `src/checkout/saga.ts` |
| M4 | Outbox relay, idempotent consumers, per-product order, replay | `src/shared/outbox.ts`, `src/shared/kafka.ts`, `src/catalog/main.ts` |
| M5 | Per-user limit, waiting room, adaptive backpressure, breakers, layered cache | `src/gateway/`, `src/shared/upstream.ts` |
| M6 | k6 script and results | `load/` |
| M7 | Correlated logs, RED metrics, dashboard, copilot, MCP server | `src/ops/` |
| G1 | Chaos test | `scripts/chaos.ts` |
| G2 | Dead-letter queue and replay | `scripts/dlq.ts` |
| Bonus | Nearest store (`"fallback":"nearest"` on reserve), restock advice (`GET /api/restock-suggestions`), Helm chart | `src/inventory/main.ts`, `src/catalog/main.ts`, `deploy/helm` |

## Operating it

**Ask what happened.** `POST /ops/api/ask {"question":"why did checkout errors spike at 20:03?"}` or use the dashboard.
It compares that window with the 15 minutes before across 18 signals and the logs, then ranks causes. With
`ANTHROPIC_API_KEY` set, Claude writes the answer from that evidence; without it, a rule engine does. Times are read in
`OPS_TZ` (default Asia/Kolkata).

**MCP.** Streamable HTTP at `/ops/mcp` with the ops token:
`claude mcp add --transport http blinkut http://localhost:8080/ops/mcp --header "Authorization: Bearer dev-ops-token"`

**Dead letters.** `npm run dlq -- list`, then `npm run dlq -- replay`. `npm run dlq -- inject orders` creates one to try.

**Rebuild the read model from events.** `curl -X POST localhost:8080/ops/api/replay -H 'authorization: Bearer dev-ops-token'`

**Break something.** `POST /ops/api/chaos {"target":"inventory","slow_ms":6000,"seconds":40}`

## Deploy

One VM: point DNS at it, install Docker, then `DOMAIN=your.host deploy/vm.sh`. That generates secrets, gets a TLS
certificate, and exposes only ports 80 and 443. Kubernetes: `deploy/helm/blinkut` (linted and schema-checked, not yet run
on a live cluster).

`EVAL_HOOKS=true` enables `/api/eval/*`, which lets anyone reset stock. Turn it off outside an evaluation.

Read next: [how it works](docs/ARCHITECTURE.md) and [walkthrough answers](docs/WALKTHROUGH.md).
