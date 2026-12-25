# Load test: smoke profile

Target: 200 reserves/s and 100 catalog reads/s, 40% of reserves on one product in one store, 600 units, 500 users, 10 s ramp and 15 s hold.

| Result | Value |
|---|---|
| **Units oversold** | **0** |
| Ledger mismatches | 0 |
| Orders left unresolved | 0 |
| HTTP requests | 7536 |
| Requests per second (over ramp and hold) | 301 |
| Error rate (5xx and connection failures) | 0.000% |
| Iterations k6 could not start | 30 |
| Reserved / sold out / asked to wait | 609 / 3365 / 0 |
| Orders confirmed / cancelled (declines) | 600 / 9 |
| Units sold (inventory ledger) | 600 |

| Latency (ms) | p50 | p95 | p99 |
|---|---|---|---|
| Reserve | 0.6 | 3.4 | 4.9 |
| Catalog read | 0.4 | 1.0 | 1.4 |
| Checkout | 2.5 | 4.7 | 9.8 |
| Checkout to CONFIRMED, seen by polling every second | 1007.0 | 2015.0 | 4007.0 |

Thresholds: all passed
