"""Applying one queued write operation to whichever environment is authoritative right now.

One DynamoDB transaction does three things, or none of them:

  1. ConditionCheck  control: epoch is still the one I read, and writes are OPEN   (the fence)
  2. Update          operations/<operationId>: ACCEPTED -> DONE                    (idempotency)
  3. Put/Update      the order in the active table, conditional on its version     (the change)

The operations table belongs to the control plane, not to Blue or Green, so the record of
"this operation already happened" survives the cutover without being copied anywhere.
"""
import time
from datetime import datetime, timezone

from . import config, control
from .models import key, new_item, pk_attr, BLUE

ACCEPTED, DONE, REJECTED = "ACCEPTED", "DONE", "REJECTED"
MAX_ATTEMPTS = 6


class WritesHeld(Exception):
    """The workflow is switching environments. The message must go back to the queue."""


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _op_done(op_id, ctl, order_id, result, reason=None):
    expr = "SET #s = :done, env = :env, epoch = :e, orderId = :oid, doneAt = :now"
    values = {":done": DONE if result != REJECTED else REJECTED, ":env": ctl["active"],
              ":e": ctl["epoch"], ":oid": order_id, ":now": now_iso(), ":accepted": ACCEPTED}
    if reason:
        expr += ", reason = :r"
        values[":r"] = reason
    return {"Update": {
        "TableName": config.OPERATIONS_TABLE,
        "Key": {"operationId": op_id},
        "UpdateExpression": expr,
        "ConditionExpression": "attribute_not_exists(operationId) OR #s = :accepted",
        "ExpressionAttributeNames": {"#s": "status"},
        "ExpressionAttributeValues": values,
    }}


def _order_change(env, msg, current, now):
    """The third item of the transaction, or None if the operation must be rejected."""
    table = config.BLUE_TABLE if env == BLUE else config.GREEN_TABLE
    cid, oid = msg["customerId"], msg["orderId"]
    if msg["type"] == "create":
        item = new_item(env, order_id=oid, customer_id=cid, items=msg["items"],
                        op_id=msg["operationId"], now=msg.get("acceptedAt", now))
        return {"Put": {"TableName": table, "Item": item,
                        "ConditionExpression": f"attribute_not_exists({pk_attr(env)})"}}
    if current is None or current.get("deleted"):
        return None
    sets = {"updatedAt": now, "version": int(current["version"]) + 1}
    if msg["type"] == "update":
        sets["status"] = msg["orderStatus"]
    elif msg["type"] == "delete":
        sets["deleted"] = True
    names = {f"#a{i}": k for i, k in enumerate(sets)}
    values = {f":a{i}": v for i, v in enumerate(sets.values())}
    values.update({":v": int(current["version"]), ":f": False})
    names.update({"#ver": "version", "#del": "deleted"})
    return {"Update": {
        "TableName": table, "Key": key(env, cid, oid),
        "UpdateExpression": "SET " + ", ".join(f"#a{i} = :a{i}" for i in range(len(sets))),
        "ConditionExpression": "#ver = :v AND #del = :f",
        "ExpressionAttributeNames": names, "ExpressionAttributeValues": values,
    }}


def process(msg):
    """Apply one operation. Returns "done", "duplicate" or "rejected"; raises WritesHeld."""
    client = config.ddb().meta.client
    ops = config.table(config.OPERATIONS_TABLE)
    for attempt in range(MAX_ATTEMPTS):
        ctl = control.get(consistent=True)
        if ctl["writes"] != control.OPEN:
            raise WritesHeld(f"writes held at epoch {ctl['epoch']}")

        op = ops.get_item(Key={"operationId": msg["operationId"]}, ConsistentRead=True).get("Item")
        if op and op.get("status") in (DONE, REJECTED):
            return "duplicate"

        env = ctl["active"]
        table = config.BLUE_TABLE if env == BLUE else config.GREEN_TABLE
        current = None
        if msg["type"] != "create":
            current = config.table(table).get_item(
                Key=key(env, msg["customerId"], msg["orderId"]), ConsistentRead=True).get("Item")

        now = now_iso()
        change = _order_change(env, msg, current, now)
        if change is None:
            items = [control.fence_check(ctl), _op_done(msg["operationId"], ctl, msg["orderId"], REJECTED,
                                                        "order not found or deleted")]
            result = "rejected"
        else:
            items = [control.fence_check(ctl), _op_done(msg["operationId"], ctl, msg["orderId"], DONE), change]
            result = "done"

        try:
            client.transact_write_items(TransactItems=items)
            return result
        except client.exceptions.TransactionCanceledException as e:
            reasons = [r.get("Code") for r in e.response.get("CancellationReasons", [])]
            if reasons and reasons[0] == "ConditionalCheckFailed":
                continue            # the fence moved under us: re-read control (may raise WritesHeld)
            if len(reasons) > 1 and reasons[1] == "ConditionalCheckFailed":
                return "duplicate"  # another delivery of this message already committed
            if len(reasons) > 2 and reasons[2] == "ConditionalCheckFailed":
                if msg["type"] == "create":
                    return "duplicate"
                continue            # someone changed the order: re-read its version and retry
            time.sleep(0.05 * (attempt + 1))   # TransactionConflict etc.
    raise RuntimeError(f"operation {msg['operationId']} not applied after {MAX_ATTEMPTS} attempts")
