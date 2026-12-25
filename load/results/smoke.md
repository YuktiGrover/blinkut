# Load test: smoke profile

Target: 200 reserves/s and 100 catalog reads/s, 40% of reserves on one product in one store, 600 units, 500 users, 10 s ramp and 15 s hold.

| Result | Value |
|---|---|
| **Units oversold** | **0** |
| Ledger mismatches | 0 |
| Orders left unresolved | 0 |
| HTTP requests | 7539 |
| Requests per second (over ramp and hold) | 302 |
| Error rate (5xx and connection failures) | 0.000% |
| Iterations k6 could not start | 39 |
| Reserved / sold out / asked to wait | 606 / 3359 / 0 |
| Orders confirmed / cancelled or refunded (order ledger) | 600 / 6 |
| Units sold (inventory ledger) | 600 |

| Latency (ms) | p50 | p95 | p99 |
|---|---|---|---|
| Reserve | 0.6 | 4.4 | 15.4 |
| Catalog read | 0.4 | 1.5 | 14.9 |
| Checkout | 3.5 | 9.0 | 16.4 |
| Checkout to CONFIRMED, seen by polling every second | 1063.0 | 3007.0 | 4015.0 |

Thresholds: all passed
