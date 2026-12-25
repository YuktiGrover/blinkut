# Load test: sustained profile

Target: 500 reserves/s and 500 catalog reads/s, 40% of reserves on one product in one store, 10000 units, 10000 users, 10 s ramp and 45 s hold.

| Result | Value |
|---|---|
| **Units oversold** | **0** |
| Ledger mismatches | 0 |
| Orders left unresolved | 0 |
| HTTP requests | 61939 |
| Requests per second (over ramp and hold) | 1126 |
| Error rate (5xx and connection failures) | 0.000% |
| Iterations k6 could not start | 0 |
| Reserved / sold out / asked to wait | 10106 / 14874 / 0 |
| Orders confirmed / cancelled or refunded (order ledger) | 10000 / 106 |
| Units sold (inventory ledger) | 10000 |

| Latency (ms) | p50 | p95 | p99 |
|---|---|---|---|
| Reserve | 2.3 | 69.3 | 162.8 |
| Catalog read | 0.6 | 8.7 | 30.1 |
| Checkout | 12.0 | 164.1 | 250.7 |
| Checkout to CONFIRMED, seen by polling every second | 2009.0 | 2384.6 | 3191.4 |

Thresholds: all passed
