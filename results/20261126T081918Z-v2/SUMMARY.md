# CloudShift run `20261126T081918Z-v2`

## Client (outside witness)

| Metric | Value |
|---|---|
| Operations sent | 2400 |
| HTTP codes | {'202': 2369, '503': 31} |
| Accepted (2xx) | 2369 |
| Accept latency p50 / p95 / max (ms) | 335.8 / 794.4 / 2793.5 |
| Accepted → applied p50 / p95 / max (s) | 0.39 / 10.05 / 17.31 |
| Operations never applied | 0 |
| Orders created by client / alive | 1382 / 1310 |
| Missing / duplicated / deleted-but-visible | 0 / 0 / 0 |
| Environment at final check | green |

## System report

| Metric | Value |
|---|---|
| Verdict | PASS |
| Writes held (ms) | 3326 |
| Queue at hold / at cutover | 2 / 29 |
| Accepted during migration | 448 |
| Accepted while writes held / now applied | 33 / 33 |
| Copy: copied / skipped (Green already newer) | 2175 / 30 |
| Sync: applied / stale (Green already had it) | 96 / 0 |
| Accepted before cutover but never applied | 0 |
| Missing / duplicate orders | 0 / 0 |
| Applied by environment@epoch | {'green@22': 353, 'blue@20': 94} |

- **validation_candidate**: ok=True, matching=2231, lagging=7, contentMismatch=0, reconciled=-, probes={'functionalErrors': [], 'greenGetP95Ms': 6.6, 'listRcuPerCustomer': {'blue': 59.5, 'green': 7.6}, 'p95LimitMs': 250, 'performanceOk': True}
- **validation_final**: ok=True, matching=2243, lagging=0, contentMismatch=0, reconciled=0, probes=-

## Step Functions timeline

| t (s) | State |
|---|---|
| 0.0 | Preflight |
| 1.1 | CopyExistingOrders |
| 1.1 | CopySegment |
| 8.9 | SegmentDone? |
| 8.9 | SegmentCopied |
| 9.1 | SegmentCopied |
| 9.1 | SegmentCopied |
| 9.1 | SegmentCopied |
| 9.1 | MarkValidating |
| 9.3 | ValidateCandidate |
| 11.3 | CandidateOk? |
| 11.3 | HoldWrites |
| 11.5 | PauseQueueConsumer |
| 11.7 | LetStreamDrain |
| 13.8 | ValidateFinal |
| 14.7 | FinalOk? |
| 14.7 | Cutover |
| 14.8 | ResumeQueueConsumer |
| 15.0 | Report |
