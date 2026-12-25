# Load test: full profile

Target: 3000 reserves/s and 1500 catalog reads/s, 40% of reserves on one product in one store, 50000 units, 10000 users, 10 s ramp and 60 s hold.

| Result | Value |
|---|---|
| **Units oversold** | **0** |
| Ledger mismatches | 0 |
| Orders left unresolved | 0 |
| HTTP requests | 189286 |
| Requests per second (over ramp and hold) | 2704 |
| Error rate (5xx and connection failures) | 0.000% |
| Iterations k6 could not start | 165476 |
| Reserved / sold out / asked to wait | 22946 / 17154 / 36204 |
| Orders confirmed / cancelled or refunded (order ledger) | 22705 / 241 |
| Units sold (inventory ledger) | 22705 |

| Latency (ms) | p50 | p95 | p99 |
|---|---|---|---|
| Reserve | 49.1 | 506.6 | 1025.0 |
| Catalog read | 8.6 | 129.7 | 334.1 |
| Checkout | 238.0 | 1015.4 | 1524.1 |
| Checkout to CONFIRMED, seen by polling every second | 3754.0 | 6511.0 | 8200.0 |

Thresholds: FAILED: t_reserve p(95)<500
