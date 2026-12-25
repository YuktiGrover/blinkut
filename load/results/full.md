# Load test: full profile

Target: 1000 reserves/s and 500 catalog reads/s, 40% of reserves on one product in one store, 15000 units, 10000 users, 10 s ramp and 30 s hold.

| Result | Value |
|---|---|
| **Units oversold** | **0** |
| Ledger mismatches | 0 |
| Orders left unresolved | 0 |
| HTTP requests | 58014 |
| Requests per second (over ramp and hold) | 1450 |
| Error rate (5xx and connection failures) | 0.000% |
| Iterations k6 could not start | 19655 |
| Reserved / sold out / asked to wait | 9768 / 7090 / 13484 |
| Orders confirmed / cancelled or refunded (order ledger) | 9665 / 103 |
| Units sold (inventory ledger) | 9665 |

| Latency (ms) | p50 | p95 | p99 |
|---|---|---|---|
| Reserve | 95.6 | 794.2 | 1498.3 |
| Catalog read | 9.5 | 319.8 | 622.5 |
| Checkout | 309.6 | 1067.8 | 1625.3 |
| Checkout to CONFIRMED, seen by polling every second | 3695.0 | 7264.0 | 8843.4 |

Thresholds: FAILED: t_browse p(95)<200, t_reserve p(95)<500
