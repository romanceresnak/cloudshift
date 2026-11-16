# Builder Center submission: CloudShift

## Title
CloudShift: change your DynamoDB keys while the app keeps taking orders

## One-line pitch
CloudShift migrates a running serverless application to a new data model while it keeps accepting user requests, and verifies data integrity before cutover.

## The problem
DynamoDB has no ALTER TABLE. When your key design is wrong (in the demo: listing a customer's orders scans the whole table), the fix is a new table. Copying data is easy. Switching a live application is not: writes that are already running land in the old table, retried messages create duplicate orders, and a copy that races with live changes can overwrite newer data with older data. Most teams either schedule downtime or switch and hope.

## What the build does
- Builds the new environment (Green) next to the old one (Blue) behind the same API URL.
- Starts change capture (DynamoDB Streams) first, then copies existing orders with a parallel scan. Every write into Green is conditional on the version, so the newer version always wins and deletes can't be resurrected.
- Validates Green while users still write to Blue: compares the business meaning of every order (not row counts), queries Green the new way, and measures read latency.
- Holds writes for a few seconds without rejecting any: the API keeps answering 202 Accepted and the requests wait in an SQS FIFO queue.
- Every write is a DynamoDB transaction that checks an epoch on a control record, so a write already running when writes are held can't commit (a fencing token enforced by DynamoDB).
- Cuts over in one conditional update, resumes the queue into Green, and writes an audit report to S3: accepted, applied, missing and duplicated operations.
- Refuses to migrate when the data doesn't match. The demo includes a broken transformation (drops cents) that validation catches; users never leave Blue.

## Serverless services and how they connect
- **Amazon API Gateway (HTTP API):** one public URL before, during and after.
- **AWS Lambda (6 functions):** API, writer, stream sync, copy, validation, workflow steps.
- **Amazon DynamoDB (on-demand):** Blue table, Green table, control record (active environment + epoch), operations table (idempotency).
- **DynamoDB Streams:** captures Blue changes during the copy.
- **Amazon SQS FIFO:** keeps write requests in order per order while writes are held; DLQs for stuck writes and lost stream records.
- **AWS Step Functions (Standard):** runs the migration: Preflight → Copy (Map state) → Validate → Hold → Pause consumer (SDK integration, no Lambda) → Final validation → Cutover → Resume → Report. Any failure before cutover returns to Blue.
- **Amazon S3:** migration reports. **Amazon CloudWatch:** logs and two alarms.

Architecture diagram: `docs/images/01-cloudshift-architecture.png`.

## How it's deployed
One AWS SAM template, deployed from a laptop or AWS CloudShell with `./scripts/deploy.sh` (sam build + sam deploy). No pipeline, nothing to patch. Every resource is pay-per-request, so it costs close to nothing when idle.

## Reuse the pattern
Change the key functions, transformation and business view in `src/cloudshift/models.py`. The fence, versioned copy, operations table and workflow stay the same. The repo includes 19 tests and a local mode against moto that runs without an AWS account.

## Demo field
⟦YouTube link, under 3 minutes⟧

---

## Video script (2:45)

| Time | Screen | Voice-over |
|---|---|---|
| 0:00–0:15 | Dashboard, Blue active. Then the "list orders" RCU tile. | "This shop lists a customer's orders by scanning the whole table. The fix is new keys. But DynamoDB has no ALTER TABLE, and the shop can't stop taking orders." |
| 0:15–0:40 | Architecture diagram | "CloudShift builds Green next to Blue. Writes go through a FIFO queue and get 202. Every write checks an epoch on a control record. Step Functions moves that record." |
| 0:40–1:00 | Dashboard: Seed 500, Start order traffic | "Five hundred orders in Blue, and live traffic: new orders and status changes, from this browser." |
| 1:00–1:40 | Press Migrate. Copy counters, VALIDATING, red HOLD band, badge moves to Green | "The stream sync starts first, then the copy. Validation compares every order's meaning. Now writes are held: the API still answers 202, the queue grows for a few seconds. Cutover. The queue empties into Green." |
| 1:40–2:00 | Step Functions console: green path | "That's the workflow. Every step, and the path it took." |
| 2:00–2:15 | Verify my orders → 0 missing, 0 duplicated. Report link. | "Checked from the outside, through the public API: nothing missing, nothing duplicated. The S3 report says the same." |
| 2:15–2:40 | Reset, Seed, Migrate with a broken transform → ABORTED, sample with different cents | "Now a broken transformation that drops the cents. Validation catches it, the migration is refused, and the shop never left Blue." |
| 2:40–2:45 | Title card | "CloudShift. Same URL, no lost orders, and a tool that knows when to say no." |

Recording tips: browser at 1440 px width, zoom 90 %, set traffic to 8/s before recording, and do one dry run first so the Lambda functions are warm.
