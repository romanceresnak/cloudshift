"""SQS FIFO -> the authoritative orders table.

FIFO rule: if a message fails, every later message in the batch is reported as failed too,
so that changes to one order are never applied out of order.
"""
import json
import logging

from cloudshift import config
from cloudshift.writes import WritesHeld, process

log = logging.getLogger()
log.setLevel(logging.INFO)

# A held message should come back soon after the workflow reopens writes,
# not after the queue's full visibility timeout.
HELD_VISIBILITY_SECONDS = 2


def handler(event, context):
    records = event.get("Records", [])
    results = {"done": 0, "duplicate": 0, "rejected": 0}
    for i, record in enumerate(records):
        try:
            msg = json.loads(record["body"])
            outcome = process(msg)
            results[outcome] += 1
            log.info(json.dumps({"op": msg["operationId"], "type": msg["type"], "outcome": outcome}))
        except WritesHeld as e:
            log.info(json.dumps({"held": str(e), "returned": len(records) - i}))
            _release(records[i:])
            return _fail_from(records, i, results)
        except Exception:
            log.exception("operation failed, will be retried")
            return _fail_from(records, i, results)
    _count(results)
    return {"batchItemFailures": []}


def _fail_from(records, i, results):
    _count(results)
    return {"batchItemFailures": [{"itemIdentifier": r["messageId"]} for r in records[i:]]}


def _release(records):
    sqs = config.client("sqs")
    for r in records:
        try:
            sqs.change_message_visibility(QueueUrl=config.ORDERS_QUEUE_URL,
                                          ReceiptHandle=r["receiptHandle"],
                                          VisibilityTimeout=HELD_VISIBILITY_SECONDS)
        except Exception:   # best effort; the visibility timeout brings it back anyway
            log.warning("could not shorten visibility for %s", r.get("messageId"))


def _count(results):
    results = {k: v for k, v in results.items() if v}
    if not results:
        return
    try:
        names = {f"#n{i}": k for i, k in enumerate(results)}
        values = {f":v{i}": v for i, v in enumerate(results.values())}
        config.table(config.CONTROL_TABLE).update_item(
            Key={"pk": "COUNTERS"},
            UpdateExpression="ADD " + ", ".join(f"#n{i} :v{i}" for i in range(len(results))),
            ExpressionAttributeNames=names, ExpressionAttributeValues=values)
    except Exception:
        log.warning("counter update failed")
