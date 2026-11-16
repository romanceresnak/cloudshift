#!/usr/bin/env python3
"""Run CloudShift on your machine, without an AWS account, against moto in server mode.

The handlers are the real ones. This script plays the managed services moto does not run:
API Gateway (a local HTTP server), the two event source mappings (SQS -> writer,
Streams -> sync) and Step Functions (the same states, in the same order, as the ASL file).

    pip install "moto[server]" boto3
    moto_server -p 5000 &
    python3 scripts/local_lab.py            # dashboard on http://127.0.0.1:8080, demo key: local-demo-key
    python3 scripts/loadgen.py --url http://127.0.0.1:8080 --seconds 120 --rate 10

Numbers measured here describe your laptop and moto, not DynamoDB. Use them to check
behaviour (nothing lost, nothing duplicated), not performance.
"""
import json
import os
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

os.environ.setdefault("AWS_ENDPOINT_URL", "http://127.0.0.1:5000")
os.environ.setdefault("AWS_DEFAULT_REGION", "eu-west-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "local")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "local")
for k, v in {"CONTROL_TABLE": "local-control", "OPERATIONS_TABLE": "local-ops", "BLUE_TABLE": "local-blue",
             "GREEN_TABLE": "local-green", "REPORTS_BUCKET": "local-reports",
             "DEMO_KEY": "local-demo-key"}.items():
    os.environ.setdefault(k, v)
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

import boto3  # noqa: E402
import botocore.client  # noqa: E402

from cloudshift import config, control  # noqa: E402
import handlers_api, handlers_backfill, handlers_steps, handlers_sync, handlers_validate, handlers_writer  # noqa: E402,E401

STATE = {"queue_enabled": True}

# moto does not isolate concurrent transactions: a failed one is rolled back by restoring a copy
# of the tables, which can undo other threads' writes after their stream records went out.
# DynamoDB gives transactions serializable isolation, so the local lab serializes DynamoDB calls.
_DDB_LOCK = threading.Lock()
_original_call = botocore.client.BaseClient._make_api_call


def _serialized_call(self, operation_name, params):
    if self.meta.service_model.service_name in ("dynamodb", "dynamodbstreams"):
        with _DDB_LOCK:
            return _original_call(self, operation_name, params)
    return _original_call(self, operation_name, params)


botocore.client.BaseClient._make_api_call = _serialized_call
LOG = lambda *a: print(time.strftime("%H:%M:%S"), *a, flush=True)  # noqa: E731


def setup():
    ddb, sqs, s3 = boto3.client("dynamodb"), boto3.client("sqs"), boto3.client("s3")
    existing = ddb.list_tables()["TableNames"]
    for name, keys, stream in [(config.CONTROL_TABLE, [("pk", "HASH")], False),
                               (config.OPERATIONS_TABLE, [("operationId", "HASH")], False),
                               (config.BLUE_TABLE, [("orderId", "HASH")], True),
                               (config.GREEN_TABLE, [("PK", "HASH"), ("SK", "RANGE")], False)]:
        if name in existing:
            continue
        kw = dict(TableName=name, BillingMode="PAY_PER_REQUEST",
                  KeySchema=[{"AttributeName": k, "KeyType": t} for k, t in keys],
                  AttributeDefinitions=[{"AttributeName": k, "AttributeType": "S"} for k, _ in keys])
        if stream:
            kw["StreamSpecification"] = {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}
        ddb.create_table(**kw)
    config.ORDERS_QUEUE_URL = sqs.create_queue(QueueName="local-orders.fifo",
                                               Attributes={"FifoQueue": "true", "VisibilityTimeout": "60"})["QueueUrl"]
    config.SYNC_DLQ_URL = sqs.create_queue(QueueName="local-sync-dlq")["QueueUrl"]
    try:
        s3.create_bucket(Bucket=config.REPORTS_BUCKET, CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass
    control.ensure()
    return ddb.describe_table(TableName=config.BLUE_TABLE)["Table"]["LatestStreamArn"]


# ------------------------------------------------------------------ event source mappings
def queue_worker():
    sqs = boto3.client("sqs")
    while True:
        if not STATE["queue_enabled"]:
            time.sleep(0.2)
            continue
        msgs = sqs.receive_message(QueueUrl=config.ORDERS_QUEUE_URL, MaxNumberOfMessages=10,
                                   WaitTimeSeconds=1).get("Messages", [])
        if not msgs:
            continue
        records = [{"messageId": m["MessageId"], "receiptHandle": m["ReceiptHandle"], "body": m["Body"]} for m in msgs]
        try:
            out = handlers_writer.handler({"Records": records}, None)
            failed = {f["itemIdentifier"] for f in out["batchItemFailures"]}
        except Exception:
            traceback.print_exc()
            failed = {m["MessageId"] for m in msgs}
        for m in msgs:
            if m["MessageId"] not in failed:
                sqs.delete_message(QueueUrl=config.ORDERS_QUEUE_URL, ReceiptHandle=m["ReceiptHandle"])


def stream_worker(stream_arn):
    streams, iters = boto3.client("dynamodbstreams"), {}
    while True:
        for shard in streams.describe_stream(StreamArn=stream_arn)["StreamDescription"]["Shards"]:
            sid = shard["ShardId"]
            if sid not in iters:
                iters[sid] = streams.get_shard_iterator(StreamArn=stream_arn, ShardId=sid,
                                                        ShardIteratorType="LATEST")["ShardIterator"]
            r = streams.get_records(ShardIterator=iters[sid], Limit=100)
            if r["Records"]:
                handlers_sync.handler({"Records": r["Records"]}, None)
            iters[sid] = r["NextShardIterator"]
        time.sleep(0.5)


# ------------------------------------------------------------------ Step Functions, same states as the ASL
class _Ctx:
    def get_remaining_time_in_millis(self):
        return 1   # one page per invocation, like a short Lambda budget


def run_workflow(state):
    step = lambda action, s, **kw: handlers_steps.handler({"action": action, "input": s, **kw}, None)  # noqa: E731
    try:
        LOG("Preflight"); state = step("preflight", state)
        LOG("CopyExistingOrders")

        def segment(seg):
            while not seg.get("done"):
                seg = handlers_backfill.handler(seg, _Ctx())
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(segment, state["segments"]))
        LOG("MarkValidating"); state = step("phase", state, phase="VALIDATING")
        LOG("ValidateCandidate"); state = handlers_validate.handler({"mode": "candidate", "input": state}, None)
        if not state["ok"]:
            raise RuntimeError(state["reasons"])
        LOG("HoldWrites"); state = step("hold", state)
        LOG("PauseQueueConsumer"); STATE["queue_enabled"] = False
        LOG("LetStreamDrain"); time.sleep(2)
        LOG("ValidateFinal"); state = handlers_validate.handler({"mode": "final", "input": state}, None)
        if not state["ok"]:
            raise RuntimeError(state["reasons"])
        LOG("Cutover"); state = step("cutover", state)
        LOG("ResumeQueueConsumer"); STATE["queue_enabled"] = True
        LOG("Report"); state = step("report", state)
        LOG("done", state["verdict"], state["reportKey"])
    except Exception as e:
        LOG("Abort:", e)
        step("abort", {**state, "error": str(e)})
        STATE["queue_enabled"] = True
        LOG("MigrationRefused")


class FakeStepFunctions:
    def start_execution(self, stateMachineArn, name, input):
        threading.Thread(target=run_workflow, args=(json.loads(input),), daemon=True).start()
        return {"executionArn": f"local:{name}"}


# ------------------------------------------------------------------ API Gateway
class Api(BaseHTTPRequestHandler):
    def _go(self):
        n = int(self.headers.get("content-length") or 0)
        event = {"rawPath": self.path.split("?")[0], "requestContext": {"http": {"method": self.command}},
                 "headers": dict(self.headers),
                 "body": self.rfile.read(n).decode() if n else None}
        try:
            r = handlers_api.handler(event, None)
        except Exception:
            traceback.print_exc()
            r = {"statusCode": 500, "headers": {"content-type": "application/json"}, "body": '{"error":"internal"}'}
        body = r["body"].encode()
        self.send_response(r["statusCode"])
        for k, v in r.get("headers", {}).items():
            self.send_header(k, v)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:      # the client gave up waiting; moto is slower than DynamoDB
            pass

    do_GET = do_POST = do_PATCH = do_DELETE = _go

    def log_message(self, *a):
        pass


def main():
    stream_arn = setup()
    config._clients["stepfunctions"] = FakeStepFunctions()
    for _ in range(int(os.environ.get("QUEUE_WORKERS", "8"))):   # Lambda scales out per message group
        threading.Thread(target=queue_worker, daemon=True).start()
    threading.Thread(target=stream_worker, args=(stream_arn,), daemon=True).start()
    port = int(os.environ.get("PORT", "8080"))
    LOG(f"CloudShift local lab on http://127.0.0.1:{port}  (moto at {os.environ['AWS_ENDPOINT_URL']})")
    ThreadingHTTPServer(("127.0.0.1", port), Api).serve_forever()


if __name__ == "__main__":
    main()
