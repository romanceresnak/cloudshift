import json
from decimal import Decimal

import pytest

from cloudshift import config, control, models
from cloudshift.copy import versioned_put
from cloudshift.writes import WritesHeld, process
import handlers_writer
from sim import http


def v1(version=3, total="49.95"):
    return {"orderId": "o-1", "customerId": "c-001", "status": "PAID", "version": version, "deleted": False,
            "items": [{"sku": "a", "qty": 3, "price": Decimal("16.65")}], "total": Decimal(total),
            "createOp": "op-1", "createdAt": "2026-11-15T10:00:00Z", "updatedAt": "2026-11-15T10:01:00Z"}


def test_transform_keeps_business_meaning():
    green = models.transform_v1_to_v2(v1())
    assert green["PK"] == "CUSTOMER#c-001" and green["SK"] == "ORDER#o-1"
    assert green["totalCents"] == 4995 and green["lines"][0]["unitCents"] == 1665
    assert models.business(models.GREEN, green) == models.business(models.BLUE, v1())


def test_broken_transform_changes_business_meaning():
    broken = models.transform_v1_to_v2(v1(), models.TRANSFORM_BROKEN)
    assert broken["totalCents"] == 4900
    assert models.business(models.GREEN, broken) != models.business(models.BLUE, v1())


def test_api_view_is_identical_for_both_models():
    assert models.api_view(models.BLUE, v1()) == models.api_view(models.GREEN, models.transform_v1_to_v2(v1()))


def test_older_version_never_overwrites_newer(aws):
    assert versioned_put(models.transform_v1_to_v2(v1(version=7)))
    assert not versioned_put(models.transform_v1_to_v2(v1(version=6)))    # late copy loses
    assert not versioned_put(models.transform_v1_to_v2(v1(version=7)))    # same version: no-op
    item = config.table(config.GREEN_TABLE).get_item(Key={"PK": "CUSTOMER#c-001", "SK": "ORDER#o-1"})["Item"]
    assert item["version"] == 7


def test_tombstone_beats_late_copy(aws):
    assert versioned_put(models.tombstone_v2(v1(version=4)))
    assert not versioned_put(models.transform_v1_to_v2(v1(version=4)))
    item = config.table(config.GREEN_TABLE).get_item(Key={"PK": "CUSTOMER#c-001", "SK": "ORDER#o-1"})["Item"]
    assert item["deleted"] is True and item["version"] == 5


def _queued(aws):
    import boto3
    sqs = boto3.client("sqs")
    m = sqs.receive_message(QueueUrl=aws["queue"], MaxNumberOfMessages=10)["Messages"]
    for x in m:
        sqs.delete_message(QueueUrl=aws["queue"], ReceiptHandle=x["ReceiptHandle"])
    return [json.loads(x["Body"]) for x in m]


def test_api_answers_202_only_after_queueing_and_is_idempotent(aws):
    body = {"operationId": "op-a", "items": [{"sku": "s", "qty": 2, "price": "10.50"}]}
    code, r = http("POST", "/customers/c-001/orders", body)
    assert code == 202 and r["status"] == "ACCEPTED"
    code2, r2 = http("POST", "/customers/c-001/orders", body)          # client retry, same id
    assert code2 == 202 and r2["orderId"] == r["orderId"]
    msgs = _queued(aws)
    assert len(msgs) == 1                                                # FIFO dedup by operationId
    assert process(msgs[0]) == "done"
    assert process(msgs[0]) == "duplicate"                              # SQS redelivery
    code3, r3 = http("POST", "/customers/c-001/orders", body)           # retry after it was applied
    assert code3 == 200 and r3["status"] == "DONE"
    items = config.table(config.BLUE_TABLE).scan()["Items"]
    assert len(items) == 1 and items[0]["total"] == Decimal("21.00")


def test_running_write_is_fenced_by_epoch(aws, monkeypatch):
    """The writer read the control record before the hold; its transaction commits after it."""
    http("POST", "/customers/c-001/orders", {"operationId": "op-f", "items": [{"sku": "s", "qty": 1, "price": "1"}]})
    msg = _queued(aws)[0]
    stale = control.get()
    real_get = control.get
    calls = {"n": 0}

    def get(consistent=True):
        calls["n"] += 1
        if calls["n"] == 1:
            # the workflow holds writes between the writer's read and its commit
            config.table(config.CONTROL_TABLE).update_item(
                Key={"pk": "ACTIVE"}, UpdateExpression="SET writes = :h, epoch = epoch + :one",
                ExpressionAttributeValues={":h": "HELD", ":one": 1})
            return stale
        return real_get(consistent)

    monkeypatch.setattr(control, "get", get)
    with pytest.raises(WritesHeld):
        process(msg)
    assert config.table(config.BLUE_TABLE).scan()["Count"] == 0
    assert config.table(config.OPERATIONS_TABLE).get_item(Key={"operationId": "op-f"})["Item"]["status"] == "ACCEPTED"


def test_writer_returns_held_messages_and_everything_after_them(aws, monkeypatch):
    monkeypatch.setattr(handlers_writer, "HELD_VISIBILITY_SECONDS", 0)
    config.table(config.CONTROL_TABLE).update_item(Key={"pk": "ACTIVE"}, UpdateExpression="SET writes = :h",
                                                   ExpressionAttributeValues={":h": "HELD"})
    records = [{"messageId": f"m{i}", "receiptHandle": "rh", "body": json.dumps(
        {"operationId": f"op{i}", "type": "create", "customerId": "c", "orderId": f"o{i}",
         "items": [{"sku": "s", "qty": 1, "price": "1"}]})} for i in range(3)]
    out = handlers_writer.handler({"Records": records}, None)
    assert [f["itemIdentifier"] for f in out["batchItemFailures"]] == ["m0", "m1", "m2"]


def test_update_of_unknown_order_is_rejected_not_retried_forever(aws):
    http("PATCH", "/customers/c-001/orders/o-nope", {"operationId": "op-u", "status": "PAID"})
    assert process(_queued(aws)[0]) == "rejected"
    op = config.table(config.OPERATIONS_TABLE).get_item(Key={"operationId": "op-u"})["Item"]
    assert op["status"] == "REJECTED"


def test_status_change_sets_the_order_status_not_the_operation_status(aws):
    """Regression: the operation's own status (ACCEPTED) once overwrote the requested order status."""
    http("POST", "/customers/c-001/orders", {"operationId": "op-c", "items": [{"sku": "s", "qty": 1, "price": "2"}]})
    assert process(_queued(aws)[0]) == "done"
    oid = config.table(config.BLUE_TABLE).scan()["Items"][0]["orderId"]
    http("PATCH", f"/customers/c-001/orders/{oid}", {"operationId": "op-s", "status": "SHIPPED"})
    assert process(_queued(aws)[0]) == "done"
    code, order = http("GET", f"/customers/c-001/orders/{oid}")
    assert code == 200 and order["status"] == "SHIPPED" and order["version"] == 2


def test_control_actions_need_the_demo_key(aws):
    import handlers_api
    r = handlers_api.handler({"rawPath": "/demo/reset", "requestContext": {"http": {"method": "POST"}},
                              "headers": {}, "body": '{"wipe": true}'}, None)
    assert r["statusCode"] == 403
