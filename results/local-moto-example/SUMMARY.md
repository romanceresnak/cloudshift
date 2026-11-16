# CloudShift run `local-moto-example`

## Client (outside witness)

| Metric | Value |
|---|---|
| Operations sent | 360 |
| HTTP codes | {'202': 360} |
| Accepted (2xx) | 360 |
| Accept latency p50 / p95 / max (ms) | 26.1 / 712.1 / 1626.8 |
| Accepted → applied p50 / p95 / max (s) | 0.04 / 2.62 / 7.11 |
| Operations never applied | 0 |
| Orders created by client / alive | 203 / 195 |
| Missing / duplicated / deleted-but-visible | 0 / 0 / 0 |
| Environment at final check | green |

## System report

| Metric | Value |
|---|---|
| Verdict | PASS |
| Writes held (ms) | 6432 |
| Queue at hold / at cutover | 0 / 20 |
| Accepted during migration | 68 |
| Accepted while writes held / now applied | 20 / 20 |
| Copy: copied / skipped (Green already newer) | 542 / 9 |
| Sync: applied / stale (Green already had it) | 38 / 0 |
| Accepted before cutover but never applied | 0 |
| Missing / duplicate orders | 0 / 0 |
| Applied by environment@epoch | {'blue@1': 37, 'green@3': 29} |

- **validation_candidate**: ok=True, matching=558, lagging=3, contentMismatch=0, reconciled=-, probes={'functionalErrors': [], 'listRcuPerCustomer': {'blue': 1, 'green': 1}, 'greenGetP95Ms': 93, 'p95LimitMs': 250, 'performanceOk': True}
- **validation_final**: ok=True, matching=569, lagging=0, contentMismatch=0, reconciled=0, probes=-

