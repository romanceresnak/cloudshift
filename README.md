# CloudShift

![CloudShift architecture](docs/images/01-cloudshift-architecture.png)

**Migrate a running serverless application to a new DynamoDB data model while it keeps accepting requests, and verify data integrity before cutover.**

DynamoDB has no `ALTER TABLE`. If your key design is wrong, the fix is a new table. CloudShift builds the new environment (Green) next to the old one (Blue), copies and syncs the data while users keep writing, proves that Green means the same as Blue, holds writes for a few seconds without rejecting any, and moves everyone to Green behind the same URL. If anything doesn't check out before the cutover, users stay on Blue.

Companion code for the article *"I Changed My DynamoDB Keys While the Shop Kept Taking Orders"* ⟦link⟧.

```
                        same URL before, during and after
 client ──► API Gateway (HTTP API) ──► ApiFunction ──┬──► reads: active table (Blue or Green)
                                                     └──► writes: operations table + SQS FIFO ──► 202 Accepted
                                                                         │
                         WriterFunction ◄────────────────────────────────┘
                         one transaction: [fence: epoch + writes=OPEN] [operation ACCEPTED→DONE] [order]
                                     │
               ┌─────────────────────┴───────────────────────┐
     Blue: orders-v1 (PK orderId) ── DynamoDB Stream ──► SyncFunction ──► Green: orders-v2
                     │                                        (newer version wins)   (PK CUSTOMER#, SK ORDER#)
                     └── BackfillFunction (parallel scan) ───────────────────────────┘

 Step Functions: Preflight → CopyExistingOrders (Map) → ValidateCandidate → HoldWrites → PauseQueueConsumer
                 → ValidateFinal (+reconcile) → Cutover → ResumeQueueConsumer → Report (S3)
                 any failure before Cutover → Abort → users stay on Blue
```

## The three numbers that make it safe

| Number | Lives on | Solves |
|---|---|---|
| **version** | every order | The copy job and the stream sync race each other. A write to Green only succeeds if its version is newer, so a late copy can never overwrite a newer change, and a delete (tombstone) can never be undone. |
| **epoch** | the control record | A write that is *already running* when the workflow holds writes. Every order write is a transaction that checks `epoch = <what I read> AND writes = OPEN`. Bumping the epoch makes that check fail, so the write cannot commit. |
| **operationId** | every request | SQS delivers at least once. The operation record goes ACCEPTED → DONE inside the same transaction as the order, so a second delivery does nothing, before and after the cutover. The operations table belongs to the control plane, so it never has to be migrated. |

## What's inside

| Path | What |
|---|---|
| `template.yaml` | The whole stack (SAM): 4 DynamoDB tables, SQS FIFO + 2 DLQs, S3, 6 Lambda functions, HTTP API, Step Functions, 2 alarms |
| `statemachine/migration.asl.json` | The migration workflow. Step Functions orchestrates; data never passes through its history |
| `src/cloudshift/` | Data models and transformation, control record and fence, versioned copy, the write transaction |
| `src/handlers_*.py` | One file per Lambda function |
| `src/ui/index.html` | Dashboard served by the API at `/`: both environments, phases, queue, traffic generator, verification |
| `scripts/loadgen.py` | Independent client: generates traffic, then verifies every order through the public API |
| `scripts/demo-run.sh` | One measured run (reset, seed, traffic, migrate, collect report and execution history) |
| `scripts/local_lab.py` | Runs everything locally against moto, no AWS account needed |
| `tests/` | 19 tests, including migrations under interleaved traffic, redeliveries, a broken transformation and a stream gap |

## Deploy (about 3 minutes)

Requirements: AWS SAM CLI, AWS CLI, Python 3.12, credentials for a test account. AWS CloudShell has all of it.

```bash
git clone https://github.com/romanceresnak/cloudshift && cd cloudshift
./scripts/deploy.sh              # sam build + sam deploy, prints the dashboard URL and demo key
```

Placing orders and reading them is public, like a real shop. **Migrate, Seed and Reset** need the demo key (header `x-demo-key`), which `deploy.sh` generates once and keeps in `~/.cloudshift-demo-key`. The dashboard asks for it the first time you press one of those buttons.

There is no pipeline and nothing to patch. Every resource is on-demand or pay-per-request, so the stack costs close to nothing when idle.

## Run the demo

Open the URL in a browser, then:

1. **Seed 500 orders** (they go straight into Blue).
2. **Start order traffic**.
3. **Migrate architecture**. Watch the copy, the validation, the short write hold (red band in the chart) and the switch to Green.
4. **Verify my orders**: every order this browser created is checked through the public API.
5. **Reset demo**, seed again, and try **Migrate with a broken transform**. Validation finds the orders whose cents were dropped and the migration is refused. Users never leave Blue.

Measured run from the command line:

```bash
./scripts/demo-run.sh            # writes results/<timestamp>-v2/SUMMARY.md
./scripts/demo-run.sh v2-broken  # must end ABORTED
```

## Run it without AWS

```bash
pip install "moto[server]" boto3
moto_server -p 5000 &
python3 scripts/local_lab.py     # dashboard on http://127.0.0.1:8080, demo key: local-demo-key
```

moto is much slower than DynamoDB and does not isolate concurrent transactions, so the local lab serializes DynamoDB calls. Use it to check behaviour, not speed. An example local run is in `results/local-moto-example/`.

## Tests

```bash
pip install pytest "moto[dynamodb,sqs,s3]" boto3
python3 -m pytest -q tests
```

## Things that will bite you

- **Scan Green before Blue when you compare them under live traffic.** The other order lets an order change between the two scans, so Green looks newer than Blue and a correct migration is refused. This happened during development; see `compare()` in `handlers_validate.py`.
- **"status" means two things.** The operation has a status (ACCEPTED, DONE) and an order has a status (PAID, SHIPPED). Storing both under one name overwrote every order status with ACCEPTED. The test `test_status_change_sets_the_order_status_not_the_operation_status` guards it.
- **Disabling the queue's event source mapping is not a fence.** A batch that is already running finishes. The epoch check inside the transaction is what stops it; pausing the mapping only keeps held messages from being retried in a loop.
- **A hard delete becomes a tombstone in Green** for an order Blue no longer has. That is expected; a *live* order that only Green has is a bug.
- **Equal row counts prove nothing.** Validation compares id, version and normalized business content of every order.
- **Stream records expire after 24 hours** and failed ones go to the sync DLQ. Validation refuses to cut over while that queue is not empty.
- **No automatic switch back after the cutover.** Once Green has taken writes, Blue is missing them. Recovery means fixing Green.

## Limits of this version

- One supported pattern: one DynamoDB table, one transformation, Blue → Green. Not a general migrator.
- Full-table validation. Fine for thousands of orders; for millions you would compare per-segment checksums.
- `/demo/seed` and `/demo/reset` are demo helpers behind a shared key, and the order API has no authentication at all. Remove the helpers and put real auth (Cognito, IAM or a Lambda authorizer) in front of the API before real users touch it.

## Recovery (REL09-BP01)

All four tables have point-in-time recovery (35 days, per-second granularity) and deletion protection. To undo a bad write, a wrong reset or a transformation bug found after the cutover:

```bash
./scripts/restore.sh cloudshift-orders-v2 2026-11-26T14:27:00Z   # a moment before the mistake, UTC
```

The script restores the table into `<table>-restored`, copies every item back into the original table (same name, so the stack and the API need no change), prints item counts before and after and the total time, and deletes the temporary table. The copy is a merge: restored items overwrite current ones, items created after the timestamp stay, and items deleted after the timestamp come back. `destroy.sh` switches deletion protection off before it deletes the stack; PITR history goes with the tables.

## Clean up

```bash
./scripts/destroy.sh
```

## License

MIT
