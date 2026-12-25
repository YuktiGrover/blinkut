# Load test: full profile

Target: 3000 reserves/s and 1500 catalog reads/s, 40% of reserves on one product in one store, 5000 units, 10000 users, 10 s ramp and 30 s hold.

| Result | Value |
|---|---|
| **Units oversold** | **0** |
| Ledger mismatches | 0 |
| Orders left unresolved | 0 |
| HTTP requests | 71825 |
| Requests per second (over ramp and hold) | 1796 |
| Error rate (5xx and connection failures) | 0.000% |
| Iterations k6 could not start | 106416 |
| Reserved / sold out / asked to wait | 5039 / 7453 / 16042 |
| Orders confirmed / cancelled or refunded (order ledger) | 4997 / 42 |
| Units sold (inventory ledger) | 4997 |

| Latency (ms) | p50 | p95 | p99 |
|---|---|---|---|
| Reserve | 71.6 | 953.9 | 1451.2 |
| Catalog read | 23.8 | 216.6 | 491.2 |
| Checkout | 530.2 | 2099.7 | 2763.2 |
| Checkout to CONFIRMED, seen by polling every second | 5862.0 | 11231.2 | 12870.2 |

Thresholds: FAILED: t_reserve p(95)<500, t_browse p(95)<200
