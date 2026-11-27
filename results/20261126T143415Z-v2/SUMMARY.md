# CloudShift run `20261126T143415Z-v2`

## Client (outside witness)

| Metric | Value |
|---|---|
| Operations sent | 2400 |
| HTTP codes | {'202': 2400} |
| Accepted (2xx) | 2400 |
| Accept latency p50 / p95 / max (ms) | 200.2 / 289.4 / 4033.7 |
| Accepted → applied p50 / p95 / max (s) | 0.2 / 1.78 / 5.6 |
| Operations never applied | 0 |
| Orders created by client / alive | 1459 / 1396 |
| Missing / duplicated / deleted-but-visible | 0 / 0 / 0 |
| Environment at final check | green |

## System report

| Metric | Value |
|---|---|
| Verdict | PASS |
| Writes held (ms) | 3549 |
| Queue at hold / at cutover | 1 / 36 |
| Accepted during migration | 1053 |
| Accepted while writes held / now applied | 35 / 35 |
| Copy: copied / skipped (Green already newer) | 2169 / 30 |
| Sync: applied / stale (Green already had it) | 112 / 0 |
| Accepted before cutover but never applied | 0 |
| Missing / duplicate orders | 0 / 0 |
| Applied by environment@epoch | {'green@26': 941, 'blue@24': 110} |

- **validation_candidate**: ok=True, matching=2237, lagging=6, contentMismatch=0, reconciled=-, probes={'functionalErrors': [], 'greenGetP95Ms': 5.2, 'listRcuPerCustomer': {'blue': 60, 'green': 8.4}, 'p95LimitMs': 250, 'performanceOk': True}
- **validation_final**: ok=True, matching=2253, lagging=0, contentMismatch=0, reconciled=0, probes=-

## Step Functions timeline

| t (s) | State |
|---|---|
| 0.0 | Preflight |
| 1.1 | CopyExistingOrders |
| 1.1 | CopySegment |
| 9.0 | SegmentDone? |
| 9.0 | SegmentCopied |
| 9.1 | SegmentCopied |
| 9.1 | SegmentCopied |
| 9.5 | SegmentCopied |
| 9.5 | MarkValidating |
| 9.7 | ValidateCandidate |
| 12.2 | CandidateOk? |
| 12.2 | HoldWrites |
| 12.3 | PauseQueueConsumer |
| 12.6 | LetStreamDrain |
| 14.6 | ValidateFinal |
| 15.7 | FinalOk? |
| 15.7 | Cutover |
| 15.8 | ResumeQueueConsumer |
| 16.0 | Report |
