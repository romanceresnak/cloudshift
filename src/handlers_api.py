"""HTTP API (API Gateway HTTP API, payload v2). The public address never changes during a migration.

Writes are accepted, not performed: the API stores the operation, puts it on the FIFO queue,
and only then answers 202 with the operation id. Reads go to the authoritative environment.
"""
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal

from boto3.dynamodb.conditions import Attr, Key

from cloudshift import config, control
from cloudshift.models import BLUE, GREEN, TRANSFORM_BROKEN, TRANSFORM_OK, api_view, key, new_item
from cloudshift.writes import ACCEPTED

DEMO_KEY = os.environ.get("DEMO_KEY", "")
PROTECTED = ("/migrations", "/demo/")
UI_PATH = os.path.join(os.path.dirname(__file__), "ui", "index.html")
VALID_STATUSES = {"CREATED", "PAID", "SHIPPED", "DELIVERED", "CANCELLED"}
OP_TTL_SECONDS = 7 * 24 * 3600


def _json(status, body, headers=None):
    def default(o):
        if isinstance(o, Decimal):
            return int(o) if o == int(o) else float(o)
        raise TypeError(type(o))
    return {"statusCode": status, "headers": {"content-type": "application/json", **(headers or {})},
            "body": json.dumps(body, default=default)}


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


# ---------------------------------------------------------------- writes: accept, queue, 202

def _accept(op):
    """Record the operation, queue it, and answer 202. Safe to retry with the same operationId."""
    ops = config.table(config.OPERATIONS_TABLE)
    op.update(status=ACCEPTED, acceptedAt=_now(), ttl=int(time.time()) + OP_TTL_SECONDS)
    try:
        ops.put_item(Item=op, ConditionExpression="attribute_not_exists(operationId)")
    except config.ddb().meta.client.exceptions.ConditionalCheckFailedException:
        existing = ops.get_item(Key={"operationId": op["operationId"]}, ConsistentRead=True)["Item"]
        if existing["status"] != ACCEPTED:   # already applied: report the outcome, do nothing
            return _json(200, _op_view(existing))
        op = existing                         # accepted before, maybe never queued: queue it again
    message = {k: op[k] for k in ("operationId", "type", "customerId", "orderId", "acceptedAt")}
    for extra in ("items", "orderStatus"):
        if extra in op and op["type"] != "delete":
            message[extra] = op[extra]
    config.client("sqs").send_message(
        QueueUrl=config.ORDERS_QUEUE_URL,
        MessageBody=json.dumps(message, default=str),
        MessageGroupId=op["orderId"],               # one order = one ordered stream of changes
        MessageDeduplicationId=op["operationId"],
    )
    _count("accepted")
    return _json(202, {"operationId": op["operationId"], "orderId": op["orderId"], "status": ACCEPTED})


def _op_view(op):
    keys = ("operationId", "type", "status", "orderId", "customerId", "env", "epoch",
            "acceptedAt", "doneAt", "reason")
    return {k: op[k] for k in keys if k in op}


def _count(name):
    config.table(config.CONTROL_TABLE).update_item(
        Key={"pk": "COUNTERS"}, UpdateExpression="ADD #n :one",
        ExpressionAttributeNames={"#n": name}, ExpressionAttributeValues={":one": 1})


def create_order(cid, body):
    items = body.get("items") or []
    if not items or not all({"sku", "qty", "price"} <= set(i) for i in items):
        return _json(400, {"error": "items: [{sku, qty, price}] required"})
    try:
        items = [{"sku": str(i["sku"]), "qty": int(i["qty"]), "price": str(Decimal(str(i["price"])))}
                 for i in items]
    except Exception:
        return _json(400, {"error": "qty must be an integer and price a decimal"})
    op_id = body.get("operationId") or str(uuid.uuid4())
    order_id = "o-" + uuid.uuid5(uuid.NAMESPACE_URL, op_id).hex[:12]   # same op id -> same order id
    return _accept({"operationId": op_id, "type": "create", "customerId": cid,
                    "orderId": order_id, "items": items})


def change_order(cid, oid, body, kind):
    op_id = body.get("operationId") or str(uuid.uuid4())
    op = {"operationId": op_id, "type": kind, "customerId": cid, "orderId": oid}
    if kind == "update":
        if body.get("status") not in VALID_STATUSES:
            return _json(400, {"error": f"status must be one of {sorted(VALID_STATUSES)}"})
        op["orderStatus"] = body["status"]      # "status" on the operation is the operation's own state
    return _accept(op)


# ---------------------------------------------------------------- reads: from the active environment

def _active_table():
    ctl = control.get_cached()
    env = ctl["active"]
    return env, config.table(config.BLUE_TABLE if env == BLUE else config.GREEN_TABLE)


def get_order(cid, oid):
    env, t = _active_table()
    r = t.get_item(Key=key(env, cid, oid), ReturnConsumedCapacity="TOTAL")
    item = r.get("Item")
    rcu = r.get("ConsumedCapacity", {}).get("CapacityUnits", 0)
    headers = {"x-cloudshift-env": env, "x-consumed-rcu": str(rcu)}
    if not item or item.get("deleted") or item.get("customerId") != cid:
        return _json(404, {"error": "not found"}, headers)
    return _json(200, api_view(env, item), headers)


def list_orders(cid):
    """The access pattern that motivated the migration.
    V1 has no key for it and must Scan the whole table; V2 reads one partition."""
    env, t = _active_table()
    items, rcu, kwargs = [], 0.0, {"ReturnConsumedCapacity": "TOTAL"}
    if env == BLUE:
        kwargs["FilterExpression"] = Attr("customerId").eq(cid)
        op = t.scan
    else:
        kwargs["KeyConditionExpression"] = Key("PK").eq(f"CUSTOMER#{cid}")
        op = t.query
    while True:
        page = op(**kwargs)
        items += page.get("Items", [])
        rcu += page.get("ConsumedCapacity", {}).get("CapacityUnits", 0)
        if "LastEvaluatedKey" not in page:
            break
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    orders = sorted((api_view(env, i) for i in items if not i.get("deleted")), key=lambda o: o["createdAt"])
    return _json(200, {"customerId": cid, "orders": orders, "env": env, "consumedRcu": rcu},
                 {"x-cloudshift-env": env, "x-consumed-rcu": str(rcu)})


def get_operation(op_id):
    op = config.table(config.OPERATIONS_TABLE).get_item(Key={"operationId": op_id}).get("Item")
    return _json(200, _op_view(op)) if op else _json(404, {"error": "not found"})


# ---------------------------------------------------------------- control plane

def status():
    ctl = control.get(consistent=True)
    attrs = config.client("sqs").get_queue_attributes(
        QueueUrl=config.ORDERS_QUEUE_URL,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])["Attributes"]
    counters = config.table(config.CONTROL_TABLE).get_item(Key={"pk": "COUNTERS"}).get("Item") or {}
    migration = control.get_migration(ctl.get("migrationId"))
    report_url = None
    if migration and migration.get("reportKey"):
        report_url = config.client("s3").generate_presigned_url(
            "get_object", Params={"Bucket": config.REPORTS_BUCKET, "Key": migration["reportKey"]},
            ExpiresIn=3600)
    return _json(200, {
        "control": ctl, "migration": migration, "reportUrl": report_url,
        "queue": {"waiting": int(attrs["ApproximateNumberOfMessages"]),
                  "inFlight": int(attrs["ApproximateNumberOfMessagesNotVisible"])},
        "counters": {k: v for k, v in counters.items() if k != "pk"},
    })


def start_migration(body):
    transform = body.get("transform", TRANSFORM_OK)
    if transform not in (TRANSFORM_OK, TRANSFORM_BROKEN):
        return _json(400, {"error": "transform must be v2 or v2-broken"})
    ctl = control.get()
    if ctl["phase"] in control.RUNNING_PHASES:
        return _json(409, {"error": f"migration {ctl.get('migrationId')} is {ctl['phase']}"})
    if ctl["active"] != BLUE:
        return _json(409, {"error": "already on green; POST /demo/reset to start over"})
    migration_id = datetime.now(timezone.utc).strftime("m-%Y%m%d-%H%M%S")
    config.client("stepfunctions").start_execution(
        stateMachineArn=config.STATE_MACHINE_ARN, name=migration_id,
        input=json.dumps({"migrationId": migration_id, "transform": transform}))
    return _json(202, {"migrationId": migration_id, "transform": transform})


# ---------------------------------------------------------------- demo helpers

def seed(body):
    """Bulk-load orders straight into Blue, so the copy job has something to copy."""
    ctl = control.get()
    if ctl["active"] != BLUE or ctl["phase"] in control.RUNNING_PHASES:
        return _json(409, {"error": "seed only before a migration, while Blue is active"})
    count = min(int(body.get("count", 500)), 5000)
    customers = int(body.get("customers", 50))
    now = _now()
    with config.table(config.BLUE_TABLE).batch_writer() as batch:
        for _ in range(count):
            n = uuid.uuid4().hex
            cid = f"c-{int(n[:6], 16) % customers:03d}"
            items = [{"sku": f"sku-{int(n[6:8], 16) % 40:02d}", "qty": 1 + int(n[8], 16) % 3,
                      "price": str(Decimal(int(n[9:12], 16) % 9000 + 99) / 100)}]
            batch.put_item(Item=new_item(BLUE, order_id="o-" + n[12:24], customer_id=cid,
                                         items=items, op_id=f"seed-{n[:12]}", now=now))
    return _json(200, {"seeded": count, "customers": customers})


def reset(body):
    """Demo only: back to Blue, empty Green. With {"wipe": true} also empties Blue and operations.
    After a successful cutover this discards everything written to Green."""
    ctl = control.get()
    if ctl["phase"] in control.RUNNING_PHASES:
        return _json(409, {"error": f"migration is {ctl['phase']}"})
    tables = [(config.GREEN_TABLE, ("PK", "SK"))]
    if body.get("wipe"):
        tables += [(config.BLUE_TABLE, ("orderId",)), (config.OPERATIONS_TABLE, ("operationId",))]
    for name, keys in tables:
        t = config.table(name)
        kwargs = {"ProjectionExpression": ", ".join(f"#k{i}" for i in range(len(keys))),
                  "ExpressionAttributeNames": {f"#k{i}": k for i, k in enumerate(keys)}}
        with t.batch_writer() as batch:
            while True:
                page = t.scan(**kwargs)
                for item in page.get("Items", []):
                    batch.delete_item(Key={k: item[k] for k in keys})
                if "LastEvaluatedKey" not in page:
                    break
                kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    config.table(config.CONTROL_TABLE).put_item(Item={
        **control.DEFAULT, "epoch": ctl["epoch"] + 1, "resetAt": _now()})
    config.table(config.CONTROL_TABLE).delete_item(Key={"pk": "COUNTERS"})
    return _json(200, {"reset": True, "active": BLUE, "wiped": bool(body.get("wipe"))})


# ---------------------------------------------------------------- routing

ROUTES = [
    ("GET", r"^/$", lambda m, b: {"statusCode": 200, "headers": {"content-type": "text/html; charset=utf-8"},
                                   "body": open(UI_PATH, encoding="utf-8").read()}),
    ("POST", r"^/customers/([\w-]+)/orders$", lambda m, b: create_order(m[1], b)),
    ("GET", r"^/customers/([\w-]+)/orders$", lambda m, b: list_orders(m[1])),
    ("GET", r"^/customers/([\w-]+)/orders/([\w-]+)$", lambda m, b: get_order(m[1], m[2])),
    ("PATCH", r"^/customers/([\w-]+)/orders/([\w-]+)$", lambda m, b: change_order(m[1], m[2], b, "update")),
    ("DELETE", r"^/customers/([\w-]+)/orders/([\w-]+)$", lambda m, b: change_order(m[1], m[2], b, "delete")),
    ("GET", r"^/operations/([\w-]+)$", lambda m, b: get_operation(m[1])),
    ("GET", r"^/status$", lambda m, b: status()),
    ("POST", r"^/migrations$", lambda m, b: start_migration(b)),
    ("POST", r"^/demo/seed$", lambda m, b: seed(b)),
    ("POST", r"^/demo/reset$", lambda m, b: reset(b)),
]


def handler(event, context):
    method = event.get("requestContext", {}).get("http", {}).get("method", "GET")
    path = event.get("rawPath", "/")
    try:
        body = json.loads(event.get("body") or "{}")
    except json.JSONDecodeError:
        return _json(400, {"error": "body must be JSON"})
    if method == "POST" and path.startswith(PROTECTED):
        headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
        if not DEMO_KEY or headers.get("x-demo-key") != DEMO_KEY:
            return _json(403, {"error": "control actions need the x-demo-key header (stack parameter DemoKey)"})
    for verb, pattern, fn in ROUTES:
        m = re.match(pattern, path)
        if m and verb == method:
            return fn(m, body)
    return _json(404, {"error": f"no route for {method} {path}"})
