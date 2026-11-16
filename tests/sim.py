"""A deterministic, single-threaded stand-in for the managed parts that moto does not run:
API Gateway (events), the SQS and DynamoDB Streams event source mappings, and Step Functions.
The handlers under test are the real ones."""
import json
import random

import boto3

import handlers_api
import handlers_backfill
import handlers_steps
import handlers_sync
import handlers_validate
import handlers_writer


def http(method, path, body=None):
    r = handlers_api.handler({"rawPath": path, "requestContext": {"http": {"method": method}},
                              "headers": {"X-Demo-Key": handlers_api.DEMO_KEY},
                              "body": json.dumps(body or {})}, None)
    return r["statusCode"], json.loads(r["body"]) if r["headers"]["content-type"].startswith("application/json") else r["body"]


class Lab:
    def __init__(self, aws, seed=7):
        self.rng = random.Random(seed)
        self.sqs = boto3.client("sqs")
        self.queue = aws["queue"]
        self.streams = boto3.client("dynamodbstreams")
        self.stream_arn = aws["stream_arn"]
        self.iterators = {}
        self.queue_enabled = True
        self.customers = [f"c-{i:03d}" for i in range(12)]
        self.created = {}          # orderId -> customerId, as seen by the client
        self.deleted = set()
        self.accepted_ops = []     # operationIds that got a 2xx
        self.statuses = []

    # ------------------------------------------------------------- traffic
    def traffic(self, n):
        for _ in range(n):
            op_id = f"op-{self.rng.getrandbits(48):012x}"
            live = [o for o in self.created if o not in self.deleted]
            r = self.rng.random()
            if len(live) < 5 or r < 0.55:
                cid = self.rng.choice(self.customers)
                code, body = http("POST", f"/customers/{cid}/orders", {
                    "operationId": op_id,
                    "items": [{"sku": f"sku-{self.rng.randint(1, 30)}", "qty": self.rng.randint(1, 3),
                               "price": f"{self.rng.randint(100, 9999) / 100:.2f}"}]})
                if code in (200, 202):
                    self.created[body["orderId"]] = cid
            else:
                oid = self.rng.choice(live)
                cid = self.created[oid]
                if r < 0.95:
                    code, body = http("PATCH", f"/customers/{cid}/orders/{oid}",
                                      {"operationId": op_id, "status": self.rng.choice(["PAID", "SHIPPED"])})
                else:
                    code, body = http("DELETE", f"/customers/{cid}/orders/{oid}", {"operationId": op_id})
                    self.deleted.add(oid)
            self.statuses.append(code)
            if code in (200, 202):
                self.accepted_ops.append(op_id)
                if self.rng.random() < 0.05:                      # client retries with the same id
                    self.statuses.append(http("POST", f"/customers/{cid}/orders",
                                              {"operationId": op_id, "items": [{"sku": "x", "qty": 1,
                                                                                 "price": "1.00"}]})[0])

    # ------------------------------------------------------------- SQS -> writer (event source mapping)
    def drain_queue(self, max_batches=1000, redeliver=0.0):
        if not self.queue_enabled:
            return 0
        processed = 0
        for _ in range(max_batches):
            msgs = self.sqs.receive_message(QueueUrl=self.queue, MaxNumberOfMessages=10,
                                            VisibilityTimeout=0).get("Messages", [])
            if not msgs:
                return processed
            records = [{"messageId": m["MessageId"], "receiptHandle": m["ReceiptHandle"], "body": m["Body"]}
                       for m in msgs]
            out = handlers_writer.handler({"Records": records}, None)
            failed = {f["itemIdentifier"] for f in out["batchItemFailures"]}
            for m in msgs:
                if m["MessageId"] not in failed and self.rng.random() >= redeliver:
                    self.sqs.delete_message(QueueUrl=self.queue, ReceiptHandle=m["ReceiptHandle"])
                processed += 1   # undeleted messages come back: an at-least-once redelivery
            if failed:
                return processed
        return processed

    def queue_depth(self):
        a = self.sqs.get_queue_attributes(QueueUrl=self.queue, AttributeNames=["ApproximateNumberOfMessages"])
        return int(a["Attributes"]["ApproximateNumberOfMessages"])

    # ------------------------------------------------------------- stream -> sync (event source mapping)
    def drain_stream(self, limit=None):
        desc = self.streams.describe_stream(StreamArn=self.stream_arn)["StreamDescription"]
        for shard in desc["Shards"]:
            sid = shard["ShardId"]
            if sid not in self.iterators:
                self.iterators[sid] = self.streams.get_shard_iterator(
                    StreamArn=self.stream_arn, ShardId=sid, ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
            r = self.streams.get_records(ShardIterator=self.iterators[sid], Limit=limit or 1000)
            if r["Records"]:
                out = handlers_sync.handler({"Records": r["Records"]}, None)
                assert out["batchItemFailures"] == []
            self.iterators[sid] = r["NextShardIterator"]

    # ------------------------------------------------------------- Step Functions, by hand
    def step(self, action, state, **extra):
        return handlers_steps.handler({"action": action, "input": state, **extra}, None)

    def validate(self, mode, state):
        return handlers_validate.handler({"mode": mode, "input": state}, None)

    def copy_segments(self, state, between_pages=None):
        """Map state: each segment is called again with its resume key until done."""
        pending = list(state["segments"])
        while pending:
            seg = pending.pop(0)
            handlers_backfill.PAGE_LIMIT = 7          # small pages, so traffic interleaves with the copy
            out = handlers_backfill.handler(seg, _OneScanPage())
            if between_pages:
                between_pages()
            if not out["done"]:
                pending.append(out)


class _OneScanPage:
    """A Lambda context that is always almost out of time: one scan page per invocation."""
    def get_remaining_time_in_millis(self):
        return 1
