# I Changed My DynamoDB Keys While the Shop Kept Taking Orders

Every time a customer opened "My orders" in my demo shop, DynamoDB read the whole table.

The table was keyed by `orderId`, and nothing else. To show one customer's orders, the app had to scan every order of every customer and throw most of them away. With about 2,250 orders that cost 60 read capacity units per customer. The fix was obvious: put each customer's orders under one partition key, and the same question costs about 8.

The fix was obvious, but DynamoDB has no `ALTER TABLE`. You can't change the key of an existing table. You create a new table, copy the data, and switch the application over. The copying is easy. The switch is where things go wrong, because the shop doesn't stop taking orders while you do it.

So I built CloudShift, a small serverless tool that does that switch for one specific pattern. It builds the new version of the application next to the old one, moves the data while users keep writing, proves that both versions mean the same thing, and only then moves everyone over. This article explains how it works, which part is actually hard, and two bugs that my own validation caught in my own code.

## What I wanted to find out

The question was simple to ask: can a weekend-sized serverless tool move a running application to a new data model without losing a single order, without creating a single duplicate, and without rejecting a single request?

"Without losing an order" is easy to claim and hard to prove. So I decided up front how I would judge it:

- **An outside witness.** A load generator places orders and changes them through the public API, remembers every operation and every order it created, and at the end checks through the same API that every order exists exactly once. It knows nothing about the migration.
- **The system's own audit.** After the switch, CloudShift compares every operation it accepted with what ended up in the new table, and writes a report to S3.
- **One number I can't hide.** For a few seconds during the switch, writes are held. I measure how long, and how many orders arrived during that time.

If you run serverless applications on DynamoDB and have ever looked at your key design and thought "I wish I could change that", this article is for you. I assume you know Lambda and DynamoDB. Everything else, I explain when it comes up.

Before you read on, two honest limits. CloudShift supports one pattern, not any architecture: one DynamoDB table, one transformation, from the old version to the new one. And the numbers below come from a small dataset and a few runs, so read them as a field report, not a benchmark.

All the code is on GitHub at [github.com/romanceresnak/cloudshift](https://github.com/romanceresnak/cloudshift). If you only want the outcome, skip to "Results". If you want to run it, "Build it yourself" takes you from an empty AWS account to a migration and back to an empty account in about ten minutes.

## The shop and its two data models

The shop is a simple order service. A customer creates an order, looks at it, lists their orders, and changes the order status (paid, shipped). Behind it are two versions of the same data:

| | Blue (today) | Green (the new version) |
|---|---|---|
| Table | `orders-v1` | `orders-v2` |
| Key | `orderId` | `PK = CUSTOMER#<id>`, `SK = ORDER#<id>` |
| Money | `total: 49.90` | `totalCents: 4990` |
| "List my orders" | Scan + filter | Query one partition |

I'll call the old environment Blue and the new one Green, as in blue/green deployments. The API returns exactly the same JSON from both, so a client can't tell which one it is talking to. That matters later, because it means the switch is invisible from the outside.

Two smaller changes ride along: Green stores money in cents instead of decimal numbers, and each order line has a `unitCents` instead of a `price`. That gives the transformation something that can go wrong, and later in this article it will.

## The architecture

[IMAGE: 01-cloudshift-architecture.png]

*CloudShift on AWS: a stable front door, two environments, and a workflow that decides which one is in charge.*

The diagram has three parts.

**The front door never changes.** One API Gateway HTTP API and one Lambda function serve the dashboard, the reads and the writes, before, during and after the migration. Reads go to whichever environment is active. Writes go into an SQS FIFO queue.

**The two environments.** Blue and Green each have their own table. A DynamoDB Stream on Blue feeds a sync function that writes every change into Green, in Green's format. A copy function moves the orders that existed before the migration started.

**The control plane.** A Step Functions workflow runs the migration. A small control table holds one record that says which environment is active, plus an operations table that remembers every write request. Step Functions starts the copy, runs the checks, and flips the control record. It never carries the orders themselves; only counts and resume keys pass through its history.

Everything is on-demand: DynamoDB in pay-per-request mode, Lambda, SQS, Step Functions Standard, S3. When nobody is migrating anything, the stack does nothing and costs close to nothing. The whole thing is one SAM template, deployed from a laptop with `sam deploy`.

| Service | What it does here |
|---|---|
| API Gateway (HTTP API) | The same public URL before, during and after |
| Lambda | API, writer, stream sync, copy, validation, workflow steps |
| DynamoDB | Blue and Green orders, the control record, the operations |
| DynamoDB Streams | Captures every change to Blue while the copy runs |
| SQS FIFO | Keeps write requests in order, per order, while writes are held |
| Step Functions | Runs the migration and decides what happens on failure |
| S3 | The migration reports |
| CloudWatch | Logs and two alarms: lost stream records and stuck write requests |

## Rule one: accepting a write is not doing a write

The first design decision is the one that makes everything else possible. A write request doesn't write anything. It does three things:

1. It records the operation (`operationId`, status `ACCEPTED`) in the operations table.
2. It puts the operation on the FIFO queue, with the order id as the message group.
3. Only after the queue confirms, it answers **202 Accepted** with the operation id.

A writer function picks the operation up and applies it to whichever environment is active at that moment. The client can ask `GET /operations/{id}` and sees `ACCEPTED`, then `DONE`.

This sounds like extra work for a demo, and it is. But it means the API never has to say no. When the migration holds writes for a few seconds, the API keeps answering 202 and the operations wait in the queue. The customer sees "processing" for a little longer. They don't see an error, and they don't see an order that disappears later.

It also means I never pretend that accepting a request is the same as completing it. Most of the bugs in migrations like this one live in the gap between those two moments.

## The three numbers that make it safe

Once writes are asynchronous, three races are left. Each one is solved by a different number, and that's the most useful thing I took from this project:

[IMAGE: 02-three-numbers.png]

*Three numbers, three races: version on every order, epoch on the control record, operation id on every request.*

### 1. The version: the copy and the sync race each other

To avoid missing orders that change while the copy runs, the stream sync starts *before* the copy. So every order can arrive in Green twice: once from the copy and once from the stream. They don't arrive in a predictable order.

Every order carries a `version` that goes up by one with every change. Every write into Green is conditional:

```python
table.put_item(
    Item=green_item,
    ConditionExpression="attribute_not_exists(PK) OR #v < :v",
    ExpressionAttributeNames={"#v": "version"},
    ExpressionAttributeValues={":v": green_item["version"]},
)
```

If the copy reads version 6 of an order while the stream has already delivered version 7, the copy's write fails its condition and Green keeps version 7. If the stream is slower, version 7 overwrites version 6 when it arrives. The order of arrival stops mattering.

Deletes need one more step. If an order is deleted from Blue and a slow copy still has the old version in hand, it could bring the order back. So a delete becomes a *tombstone* in Green: a record marked `deleted` with a version one higher than the last real one. The late copy is older, so it loses.

In my AWS run, the copy found Green already up to date or newer 37 times: the stream had got there first with a newer version, and the copy's older write simply failed its condition. That's the race actually happening, and the version absorbing it.

### 2. The epoch: the write that is already running

This is the part I'd have got wrong without thinking about it for a while.

To switch from Blue to Green safely, you have to stop writes to Blue, let Green catch up, and then point writes at Green. The obvious way to stop writes is to pause the queue consumer: disable the Lambda event source mapping. It doesn't work. A batch that the writer already picked up keeps running. It read "Blue is active" a few milliseconds ago, and it will write to Blue after you think Blue is frozen. Green never sees that write.

So the control record carries an **epoch**, a number that goes up every time write authority changes. And every write to an orders table is a DynamoDB transaction that checks the epoch inside the same transaction:

```python
client.transact_write_items(TransactItems=[
    {"ConditionCheck": {                      # 1. the fence
        "TableName": CONTROL_TABLE, "Key": {"pk": "ACTIVE"},
        "ConditionExpression": "epoch = :e AND writes = :open",
        "ExpressionAttributeValues": {":e": epoch_i_read, ":open": "OPEN"}}},
    {"Update": {...operation ACCEPTED -> DONE...}},   # 2. idempotency
    {"Put":    {...the order, in Blue's or Green's format...}},  # 3. the change
])
```

When the workflow holds writes, it sets `writes = HELD` and increases the epoch in one conditional update. From that moment, every transaction that read the old epoch fails its first check, whether it started before the hold or after it. The writer sees the failure, re-reads the control record, finds `HELD`, and puts the message back in the queue.

If you've read Martin Kleppmann's article on distributed locking, this is a fencing token. The difference is that DynamoDB checks it for me, atomically, in the same transaction as the write. That works because DynamoDB transactions can check one item and write others across tables in the same account and Region, with serializable isolation against other writes.

Pausing the queue consumer is still useful. It stops held messages from being retried in a loop. But it's a convenience, not the safety mechanism.

The report shows whether the fence held. CloudShift records the environment and epoch of every applied operation. In my AWS run, 110 operations were applied to Blue at epoch 5 and 1,467 to Green at epoch 7. (The numbers start above 1 because every demo reset also bumps the epoch.) Nothing was applied at epoch 6, the epoch of the hold.

### 3. The operation id: SQS delivers at least once

A Lambda function reading from SQS can receive the same message twice. If the writer creates an order twice, the customer gets two orders.

Every request carries an `operationId`. Step 2 of the transaction above moves the operation from `ACCEPTED` to `DONE`, on condition that it's still `ACCEPTED`. A second delivery fails that condition and does nothing. A client that retries with the same id gets the same order id back.

There's a detail here that saved a lot of work. The operations table doesn't belong to Blue or to Green. It belongs to the control plane. So the record that says "this operation already happened" survives the switch without being copied anywhere. A message that was applied to Blue just before the hold and delivered again after the switch to Green is still recognized as a duplicate.

## The switch, step by step

[IMAGE: 03-cutover-timeline.png]

*The cutover: writes are held for a few seconds, the API keeps accepting, and the queue empties into Green.*

Here is what the Step Functions workflow does, with the times from my AWS run:

1. **Preflight.** Blue is active, Green is empty, no other migration runs. The phase becomes `SYNCING`, so the stream sync starts writing into Green.
2. **Copy existing orders.** A Map state runs four parallel scan segments. Each Lambda call copies pages until its time budget runs low, then returns a resume key, and the Map state calls it again. About 8 seconds for 2,173 orders.
3. **Validate the candidate.** Users still write to Blue. More on the checks in the next section. 2.5 seconds.
4. **Hold writes.** `writes = HELD`, epoch + 1. The API keeps answering 202.
5. **Pause the queue consumer.** A Step Functions SDK call: `lambda:updateEventSourceMapping` with `Enabled: false`. No Lambda function needed.
6. **Wait two seconds** for the stream to deliver Blue's last changes.
7. **Final validation.** Blue is frozen now, so Green must match it exactly. Anything still missing is copied from Blue, then everything is compared again.
8. **Cutover.** `active = green`, `writes = OPEN`, epoch + 1, in one conditional update.
9. **Resume the queue consumer.** The waiting operations are applied to Green.
10. **Report.** Wait for the queue to drain, audit every operation against Green, write the report to S3.

From preflight to cutover took 16 seconds. Writes were held for **3,577 ms**. During that time the API accepted **35** operations, and all 35 were applied to Green after the switch. The slowest customer waited 4.3 seconds between the 202 and the order being applied; the median was 0.09 seconds and the 95th percentile 0.13 seconds.

If anything fails before step 8, the workflow returns writes to Blue and nobody notices more than a short delay. After step 8 it doesn't switch back automatically. Green has taken writes that Blue never saw, so switching back would lose them. In this version, recovery after the cutover means fixing Green. Keeping Blue around doesn't make a rollback safe by itself, and I didn't want the dashboard to suggest that it does.

## What "the same data" means

The tempting check is to count rows: Blue has as many orders as Green, done. Equal counts prove almost nothing: a transformation that drops the cents from every price produces exactly the same number of rows.

So validation compares meaning, not storage. For every order, it builds a business view from both tables: id, customer, status, lines as (sku, quantity, cents), total in cents, version, deleted flag and the operation that created it. Blue's `49.90` and Green's `4990` become the same number. Then it compares those views order by order.

It runs twice, with different rules:

| | Candidate check | Final check |
|---|---|---|
| When | Users still write to Blue | Writes are held, Blue is frozen |
| Green behind Blue | Allowed: the sync is catching up | Copied from Blue, then compared again |
| Same version, different content | Refuse: the transformation is wrong | Refuse |
| A live order only Green has | Refuse | Refuse |
| Lost stream records (sync DLQ not empty) | Refuse | Refuse |
| Extra probes | Query each customer the new way; p95 of reads from Green | - |

The probes are read-only, so they can't change a real order.

## Two bugs my validator caught in my own code

I wrote the validation to catch mistakes in a transformation. The first thing it caught was a mistake in CloudShift, and investigating it turned up a second one. Both showed up in my first local run with real concurrent traffic, after all the single-threaded tests had passed, and both are worth knowing about if you build something similar.

**The order of the two scans.** The first version of the comparison scanned Blue, then scanned Green. Under traffic, a correct migration was refused: one order was newer in Green than in Blue. It wasn't. It changed after the Blue scan had passed it and before the Green scan reached it, and the sync was fast enough to deliver the change in between. Every version in Green was copied from Blue earlier, so if you scan Green *first*, Green can only look behind Blue, never ahead. Behind is lag, which is allowed. Ahead would be a real error. Swapping two lines fixed it.

**"status" meant two things.** An operation has a status (`ACCEPTED`, `DONE`). An order has a status (`PAID`, `SHIPPED`). My API stored the requested order status in a field called `status` on the operation, and a line later set the operation's own `status` to `ACCEPTED`. Every status change turned the order's status into `ACCEPTED`. I found it while looking at the order the validator had flagged for the first bug: its status was `ACCEPTED`, which isn't an order status at all. My tests had checked that a status change created a new version, never what the status was.

The second one is embarrassing. I'm keeping it in the article because of how it was found: by reading the actual orders the validator pointed at, not a count. Both bugs now have their own regression tests.

The scan-order lesson came back once more, on AWS. My first real run ended with the report saying `CHECK`: 4 orders missing. The outside witness, checking every order one by one, found none missing. The report read Green first and the operations table second, while traffic was still flowing, so orders created between the two reads looked missing. Same mistake, different function. I swapped the two reads, redeployed and ran it again; the numbers below are from that second run. I'm glad I built the outside witness: without it I couldn't have told a broken migration from a broken report.

AWS found one more thing while I was recording the demo. The HoldWrites step failed with `TransactionConflictException`. Every order write checks the control record inside a transaction, and while such a transaction is in flight, DynamoDB refuses a plain update of that same item. The workflow did exactly what it should on failure: it went to `Abort`, reopened writes on Blue, and nothing was lost. But a migration that gives up because the shop is busy isn't much use, so the control-record updates now retry for a moment when they hit that conflict. The epoch fence makes order writes safe; it also means the fence itself is briefly locked by the writes it protects.

## When the migration should be refused

A tool like this is only trustworthy if it says no when it should. So the dashboard has a second button: **Migrate with a broken transform**. It uses a transformation with a realistic bug: it converts prices to cents with `int(price) * 100`, which drops the cents. `49.90` becomes `4900`.

[IMAGE: 04-broken-transform-refused.png]

*The candidate check finds orders whose cents were dropped. The workflow refuses the migration and users stay on Blue.*

On AWS, the candidate check found 2,222 orders that differ in content and showed the first few side by side: same order, same version, different total. Twelve seconds after it started, the workflow went to `Abort`, the control record stayed on Blue with writes open, and the order traffic never stopped: all 600 operations sent during that run were answered with 202 and applied to Blue, and the outside witness found nothing missing. Orders whose prices happened to be whole numbers passed unchanged. A bug that hits fewer orders could easily slip past a sample; a comparison of every order doesn't let it.

## Results

[IMAGE: 05-client-view.png]

*Same URL throughout: what the client saw during the migration. The red band is the write hold.*

| | Value (AWS, eu-west-1) |
|---|---|
| Orders in Blue at the candidate check | 2,253 (2,000 seeded, the rest from live traffic) |
| Traffic during the run | 10 operations per second for 240 s |
| Requests sent / answered 202 / errors | 2,400 / 2,397 / 3 (HTTP 503, in the first seconds after a redeploy, before the migration started) |
| Preflight to cutover | 16 s |
| Writes held | 3,577 ms |
| Operations accepted while writes were held | 35 (all applied after the switch) |
| 202 -> applied, p50 / p95 / max | 0.09 / 0.13 / 4.3 s |
| Accepted operations never applied | 0 of 2,397 |
| Missing orders (client check) | 0 of 1,376 |
| Duplicated orders (client check) | 0 |
| Deleted orders that came back | 0 of 81 |
| "List my orders", read capacity per customer | Blue 60 RCU, Green 8.2 RCU |
| p95 of a single read from Green | 7.4 ms |
| Broken transformation | refused after 12 s, 2,222 orders flagged, users stayed on Blue (600 of 600 operations applied, 0 missing) |
| Automated tests | 19, including migrations under interleaved traffic, redelivered messages, a stream gap and a broken transformation |

## Build it yourself

All the code is in [github.com/romanceresnak/cloudshift](https://github.com/romanceresnak/cloudshift). You need an AWS account where you can create IAM roles, and AWS CloudShell, which already has the SAM CLI, the AWS CLI and Python.

### 1. Deploy

```bash
git clone https://github.com/romanceresnak/cloudshift && cd cloudshift
./scripts/deploy.sh
```

About three minutes later the script prints two things: the URL of the dashboard and API, and a demo key. Placing and reading orders is public, like a real shop. Migrate, Seed and Reset need the key, so a stranger with the URL can't empty your tables.

### 2. Run the demo in the browser

1. Open the URL. Press **Seed 500 orders** and enter the demo key.
2. Press **Start order traffic**. Your browser now places and changes orders.
3. Press **Migrate architecture**. Watch the copy counters, the phases, the red band while writes are held, and the badge moving from Blue to Green.
4. Press **Verify my orders**. Every order your browser created is checked through the public API.
5. Press **Reset demo**, seed again, and press **Migrate with a broken transform**.

### 3. A measured run

```bash
./scripts/demo-run.sh            # reset, seed 2,000, 10 ops/s for 4 minutes, migrate after 30 s
./scripts/demo-run.sh v2-broken  # must end ABORTED
```

Each run writes a folder under `results/` with the client's view, the S3 report, the Step Functions history and a `SUMMARY.md` with the numbers from this article.

### 4. Without an AWS account

```bash
pip install "moto[server]" boto3
moto_server -p 5000 &
python3 scripts/local_lab.py     # http://127.0.0.1:8080, demo key: local-demo-key
```

The handlers are the real ones. The script plays API Gateway, the two event source mappings and Step Functions. Use it to check behaviour, not speed: moto is much slower than DynamoDB, and it doesn't isolate concurrent transactions, so the local lab runs DynamoDB calls one at a time.

### 5. Clean up

```bash
./scripts/destroy.sh
```

It empties the reports bucket and deletes the stack.

### Reusing the pattern for your own table

You change three things: the two key functions and the transformation in `src/cloudshift/models.py`, the business view that validation compares, and the write operations your API accepts. The fence, the versioned copy, the operations table and the workflow stay as they are. If your application writes synchronously today, rule one is the real cost of adopting this: the writes have to go through a queue first.

## Limits of this version

- **One pattern.** One table, one transformation, Blue to Green. Not a general migrator.
- **Full comparison.** Validation reads both tables completely. That's fine for thousands of orders. For millions, you would compare checksums per scan segment.
- **Writes become asynchronous.** Clients have to live with 202 and poll for the result, or receive it some other way.
- **No automatic way back after the cutover.** A reverse migration would be its own, equally careful process.
- **No real authentication.** The demo key protects the control actions. The order API itself is open, which is fine for a demo and nothing else.
- **A handful of runs.** On a small dataset, in one Region.

## So, does it work?

For the pattern it supports, yes. In the measured run, writes were held for 3.6 seconds, every one of the 2,397 accepted operations was applied, and the outside witness found no missing, duplicated or resurrected order. Three requests did get an error, a 503 in the first seconds after I had redeployed, before the migration even started. That's a reminder that "never rejects a request" is a property of the migration, not of the whole system. When the transformation was wrong, CloudShift refused to switch and nobody left Blue.

The copying turned out to be the easy part. The hard part was everything around the moment of the switch, and it came down to three numbers. A version on every order, so the copy and the sync can race without harm. An epoch on the control record, so a write that is already running can't land in the old table. An operation id on every request, kept outside both environments, so a retried message can't create a second order on either side of the switch.

If you take one thing from this article, take the epoch. Pausing the thing that sends writes isn't the same as stopping writes. Something has to check, at the moment of the write, whether the writer is still allowed to write.

Have you ever had to change a DynamoDB key design on a live table? I'd like to know how you handled the moment of the switch.

## Sources

1. Amazon DynamoDB Transactions: how it works (isolation levels, conditions across tables): https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html
2. Change data capture for DynamoDB Streams (24-hour retention, ordering per shard): https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html
3. Lambda parameters for DynamoDB event source mappings (MaximumRecordAgeInSeconds, on-failure destinations): https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-params.html
4. Using Lambda with Amazon SQS (FIFO message groups, batch item failures): https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html
5. Best practices for partial batch responses with SQS (AWS Prescriptive Guidance): https://docs.aws.amazon.com/prescriptive-guidance/latest/lambda-event-filtering-partial-batch-responses-for-sqs/best-practices-partial-batch-responses.html
6. Step Functions integrations with AWS SDK services: https://docs.aws.amazon.com/step-functions/latest/dg/supported-services-awssdk.html
7. Martin Kleppmann, How to do distributed locking (fencing tokens): https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html
8. Code for this article: https://github.com/romanceresnak/cloudshift
