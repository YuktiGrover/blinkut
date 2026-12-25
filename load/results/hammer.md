# Load test: hammer profile

Target: 3000 reserves/s and 1500 catalog reads/s, 100% of reserves on one product in one store, 2000 units, 10000 users, 10 s ramp and 45 s hold.

| Result | Value |
|---|---|
| **Units oversold** | **0** |
| Ledger mismatches | 0 |
| Orders left unresolved | 0 |
| HTTP requests | 227212 |
| Requests per second (over ramp and hold) | 4131 |
| Error rate (5xx and connection failures) | 0.000% |
| Iterations k6 could not start | 131 |
| Reserved / sold out / asked to wait | 2019 / 147966 / 0 |
| Orders confirmed / cancelled or refunded (order ledger) | 2000 / 19 |
| Units sold (inventory ledger) | 2000 |

| Latency (ms) | p50 | p95 | p99 |
|---|---|---|---|
| Reserve | 0.3 | 5.3 | 106.0 |
| Catalog read | 0.3 | 2.0 | 23.8 |
| Checkout | 74.3 | 221.6 | 269.3 |
| Checkout to CONFIRMED, seen by polling every second | 2086.0 | 3135.7 | 3323.8 |

Thresholds: all passed
