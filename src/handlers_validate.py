"""Validation of the Green candidate.

candidate  Runs while users still write to Blue. Lag is expected and allowed;
           a content difference at the same version is not (that is a transformation bug).
           Also runs the functional and performance probes against Green, read-only.
final      Runs while writes are held. Blue is frozen, so Green must match it exactly.
           Remaining lag is reconciled from Blue, then everything is compared again.

Equal row counts prove nothing. Every order is compared by id, version and normalized
business content (lines, cents, status, deleted flag, creating operation).
"""
import random
import statistics
import time

from boto3.dynamodb.conditions import Attr, Key

from cloudshift import config, control
from cloudshift.copy import scan_all, versioned_put
from cloudshift.models import BLUE, GREEN, business, transform_v1_to_v2

SAMPLE_LIMIT = 5
PROBE_CUSTOMERS = 5
PROBE_READS = 40
P95_LIMIT_MS = 250


def compare():
    # Green first, Blue second. Users keep writing to Blue during the candidate check, and every
    # Green version was copied from Blue earlier, so with this order Green can only look *behind*
    # Blue, never ahead. Scanning Blue first made a correct migration fail: an order changed
    # between the two scans and appeared newer in Green than in the older Blue snapshot.
    green = {i["orderId"]: i for i in scan_all(config.GREEN_TABLE)}
    blue = {i["orderId"]: i for i in scan_all(config.BLUE_TABLE)}
    result = {"blueOrders": len(blue), "greenOrders": len(green),
              "matching": 0, "lagging": [], "contentMismatch": [], "greenAhead": [], "extraInGreen": []}
    for oid, b_item in blue.items():
        b = business(BLUE, b_item)
        g = business(GREEN, green.get(oid))
        if g is None or g["version"] < b["version"]:
            result["lagging"].append(oid)
        elif g["version"] > b["version"]:
            result["greenAhead"].append(oid)
        elif g != b:
            result["contentMismatch"].append({"orderId": oid, "blue": b, "green": g})
        else:
            result["matching"] += 1
    # A tombstone in Green for an order that is gone from Blue is the expected result of a hard
    # delete in Blue (the app itself only soft-deletes). A live order only Green has is a bug.
    result["extraInGreen"] = [oid for oid, g in green.items() if oid not in blue and not g.get("deleted")]
    result["tombstonesForHardDeletes"] = sum(1 for oid, g in green.items() if oid not in blue and g.get("deleted"))
    return result, blue, green


def _hard_failures(r):
    return len(r["contentMismatch"]) + len(r["greenAhead"]) + len(r["extraInGreen"])


def _summary(r):
    return {
        "blueOrders": r["blueOrders"], "greenOrders": r["greenOrders"], "matching": r["matching"],
        "lagging": len(r["lagging"]), "contentMismatch": len(r["contentMismatch"]),
        "greenAhead": len(r["greenAhead"]), "extraInGreen": len(r["extraInGreen"]),
        "tombstonesForHardDeletes": r["tombstonesForHardDeletes"],
        "samples": (r["contentMismatch"][:SAMPLE_LIMIT] + r["greenAhead"][:SAMPLE_LIMIT]
                    + r["extraInGreen"][:SAMPLE_LIMIT]),
    }


def probes(blue_items, green_items):
    """Functional + performance probes against Green. Read-only, so they cannot touch real orders.

    The functional probe asks Green the V2 way (Query one customer partition) and checks the answer
    against every Green item of that customer. That proves the new access pattern works on the
    migrated data; whether the data itself is complete is compare()'s job."""
    customers = sorted({i["customerId"] for i in blue_items.values()})
    picked = random.sample(customers, min(PROBE_CUSTOMERS, len(customers)))
    green, blue = config.table(config.GREEN_TABLE), config.table(config.BLUE_TABLE)
    functional_errors, blue_rcu, green_rcu = [], 0.0, 0.0
    for cid in picked:
        expected = sorted(oid for oid, i in green_items.items() if i["customerId"] == cid)
        r = green.query(KeyConditionExpression=Key("PK").eq(f"CUSTOMER#{cid}"),
                        ConsistentRead=True, ReturnConsumedCapacity="TOTAL")
        got = {i["orderId"] for i in r["Items"]}
        wrong_owner = [i["orderId"] for i in r["Items"] if i["customerId"] != cid]
        green_rcu += r.get("ConsumedCapacity", {}).get("CapacityUnits", 0)
        # Green only grows during the check (tombstones stay), so the query must return at least
        # everything the earlier scan saw for this customer, and nothing of another customer.
        missing = [oid for oid in expected if oid not in got]
        if missing or wrong_owner:
            functional_errors.append({"customerId": cid, "missing": missing[:5], "wrongOwner": wrong_owner[:5]})
        # the same question asked the V1 way, to measure what the new key design saves
        kwargs = {"FilterExpression": Attr("customerId").eq(cid), "ReturnConsumedCapacity": "TOTAL"}
        while True:
            page = blue.scan(**kwargs)
            blue_rcu += page.get("ConsumedCapacity", {}).get("CapacityUnits", 0)
            if "LastEvaluatedKey" not in page:
                break
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    latencies, sample = [], random.sample(list(blue_items.values()), min(PROBE_READS, len(blue_items)))
    for item in sample:
        t0 = time.perf_counter()
        green.get_item(Key={"PK": f"CUSTOMER#{item['customerId']}", "SK": f"ORDER#{item['orderId']}"})
        latencies.append((time.perf_counter() - t0) * 1000)
    p95 = (statistics.quantiles(latencies, n=20)[18] if len(latencies) >= 20
           else max(latencies, default=0.0))
    n = max(len(picked), 1)
    return {
        "functionalErrors": functional_errors,
        "listRcuPerCustomer": {"blue": round(blue_rcu / n, 1), "green": round(green_rcu / n, 1)},
        "greenGetP95Ms": round(p95, 1), "p95LimitMs": P95_LIMIT_MS,
        "performanceOk": p95 <= P95_LIMIT_MS,
    }


def _sync_dlq_depth():
    if not config.SYNC_DLQ_URL:
        return 0
    attrs = config.client("sqs").get_queue_attributes(
        QueueUrl=config.SYNC_DLQ_URL, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"])


def handler(event, context):
    event = {**event.get("input", {}), **{k: v for k, v in event.items() if k != "input"}}
    mode, migration_id = event["mode"], event["migrationId"]
    ctl = control.get(consistent=True)
    transform = ctl.get("transform", "v2")
    out = dict(event)
    dlq = _sync_dlq_depth()

    if mode == "candidate":
        r, blue_items, green_items = compare()
        probe = probes(blue_items, green_items)
        reasons = []
        if _hard_failures(r):
            reasons.append(f"{_hard_failures(r)} orders differ in content (transformation)")
        if probe["functionalErrors"]:
            reasons.append(f"{len(probe['functionalErrors'])} customers list different orders in Green")
        if not probe["performanceOk"]:
            reasons.append(f"Green p95 {probe['greenGetP95Ms']} ms > {P95_LIMIT_MS} ms")
        if dlq:
            reasons.append(f"{dlq} stream records could not be synced (gap)")
        result = {"mode": mode, **_summary(r), "probes": probe, "syncDlq": dlq,
                  "ok": not reasons, "reasons": reasons}
    else:
        r, blue_items, _ = compare()
        reconciled = 0
        for oid in r["lagging"]:                      # Blue is frozen: it is the truth now
            if versioned_put(transform_v1_to_v2(blue_items[oid], transform)):
                reconciled += 1
        if r["lagging"]:
            r, _, _ = compare()
        reasons = []
        if _hard_failures(r) or r["lagging"]:
            reasons.append("Green does not match frozen Blue")
        if dlq:
            reasons.append(f"{dlq} stream records could not be synced (gap)")
        result = {"mode": mode, **_summary(r), "reconciled": reconciled, "syncDlq": dlq,
                  "ok": not reasons, "reasons": reasons}

    control.set_migration(migration_id, **{f"validation_{mode}": result})
    out[f"validation_{mode}"] = {k: v for k, v in result.items() if k != "samples"}
    out["ok"] = result["ok"]
    out["reasons"] = result["reasons"]
    return out
