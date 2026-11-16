"""Workflow steps that change who is authoritative. Called by the Step Functions state machine.

    preflight  -> phase SYNCING (stream sync starts applying to Green), returns copy segments
    phase      -> sets a display phase (VALIDATING)
    hold       -> writes HELD, epoch + 1   (every running write to Blue is now fenced off)
    cutover    -> active green, writes OPEN, epoch + 1
    abort      -> back to Blue with writes OPEN, whatever phase we failed in (except after cutover)
    report     -> waits for the queue to drain, audits operations against Green, writes S3 report
"""
import html
import json
import time
from collections import Counter
from datetime import datetime, timezone

from cloudshift import config, control
from cloudshift.copy import scan_all
from cloudshift.models import BLUE, GREEN
from cloudshift.writes import ACCEPTED, DONE, REJECTED, now_iso

TOTAL_SEGMENTS = 4
DRAIN_TIMEOUT_SECONDS = 90


def _update_control(set_expr, condition, values, names=None):
    names = {"#p": "phase", "#w": "writes", "#e": "epoch", "#a": "active", "#m": "migrationId",
             "#t": "transform", **(names or {})}
    used = {k: v for k, v in names.items() if k in set_expr or k in condition}
    # Every order write checks the control record inside a transaction. While such a transaction
    # is in flight, DynamoDB rejects a plain update of that item with TransactionConflictException.
    # The writes are short, so retrying for a moment is enough.
    for attempt in range(20):
        try:
            return config.table(config.CONTROL_TABLE).update_item(
                Key={"pk": control.CONTROL_PK}, UpdateExpression=set_expr, ConditionExpression=condition,
                ExpressionAttributeNames=used, ExpressionAttributeValues=values, ReturnValues="ALL_NEW",
            )["Attributes"]
        except config.ddb().meta.client.exceptions.TransactionConflictException:
            time.sleep(0.05 * (attempt + 1))
    raise RuntimeError("control record stayed locked by order transactions")


def _queue_depth():
    attrs = config.client("sqs").get_queue_attributes(
        QueueUrl=config.ORDERS_QUEUE_URL,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]) + int(attrs["ApproximateNumberOfMessagesNotVisible"])


def preflight(event):
    mid, transform = event["migrationId"], event.get("transform", "v2")
    control.ensure()
    if config.table(config.GREEN_TABLE).scan(Limit=1, Select="COUNT")["Count"]:
        raise RuntimeError("Green table is not empty; POST /demo/reset first")
    _update_control(
        "SET #p = :syncing, #m = :m, #t = :t, startedAt = :now",
        "#a = :blue AND #w = :open AND NOT #p IN (:syncing, :validating, :hold, :cutover)",
        {":syncing": control.SYNCING, ":validating": control.VALIDATING, ":hold": control.HOLD,
         ":cutover": control.CUTOVER, ":m": mid, ":t": transform, ":now": now_iso(),
         ":blue": BLUE, ":open": control.OPEN})
    control.set_migration(mid, migrationId=mid, transform=transform, startedAt=now_iso(), status="RUNNING")
    return {**event, "segments": [{"migrationId": mid, "segment": s, "totalSegments": TOTAL_SEGMENTS}
                                  for s in range(TOTAL_SEGMENTS)]}


def phase(event):
    _update_control("SET #p = :p", "#m = :m", {":p": event["phase"], ":m": event["migrationId"]})
    return event


def hold(event):
    mid = event["migrationId"]
    new = _update_control(
        "SET #w = :held, #p = :hold, #e = #e + :one, holdStartedAt = :now",
        "#m = :m AND #w = :open AND #p IN (:syncing, :validating)",
        {":held": control.HELD, ":hold": control.HOLD, ":one": 1, ":now": now_iso(), ":m": mid,
         ":open": control.OPEN, ":syncing": control.SYNCING, ":validating": control.VALIDATING})
    control.set_migration(mid, holdStartedAt=new["holdStartedAt"], holdEpoch=int(new["epoch"]),
                          queueAtHold=_queue_depth())
    return {**event, "holdEpoch": int(new["epoch"])}


def cutover(event):
    mid = event["migrationId"]
    new = _update_control(
        "SET #a = :green, #w = :open, #p = :cutover, #e = #e + :one, cutoverAt = :now",
        "#m = :m AND #p = :hold AND #w = :held",
        {":green": GREEN, ":open": control.OPEN, ":cutover": control.CUTOVER, ":one": 1,
         ":now": now_iso(), ":m": mid, ":hold": control.HOLD, ":held": control.HELD})
    held_ms = _ms_between(new["holdStartedAt"], new["cutoverAt"])
    control.set_migration(mid, cutoverAt=new["cutoverAt"], cutoverEpoch=int(new["epoch"]),
                          writesHeldMs=held_ms, queueAtCutover=_queue_depth())
    return {**event, "cutoverEpoch": int(new["epoch"]), "writesHeldMs": held_ms}


def abort(event):
    """Called from every Catch and from failed validations. Users stay on (or return to) Blue."""
    mid = event["migrationId"]
    ctl = control.get()
    reason = json.dumps(event.get("error") or event.get("reasons") or "validation failed", default=str)[:1000]
    if ctl.get("migrationId") != mid:
        return {**event, "aborted": False, "note": "another migration owns the control record"}
    if ctl["phase"] == control.CUTOVER or ctl["active"] == GREEN:
        # Green may already hold writes that Blue never saw. Switching back would lose them.
        control.set_migration(mid, status="FAILED_AFTER_CUTOVER", reason=reason)
        return {**event, "aborted": False, "note": "after cutover: fix forward on Green"}
    _update_control(
        "SET #w = :open, #p = :aborted, #e = #e + :one, abortReason = :r",
        "#m = :m AND #a = :blue",
        {":open": control.OPEN, ":aborted": control.ABORTED, ":one": 1, ":r": reason, ":m": mid, ":blue": BLUE})
    control.set_migration(mid, status="ABORTED", reason=reason, abortedAt=now_iso())
    return {**event, "aborted": True}


def report(event, context=None):
    mid = event["migrationId"]
    deadline = time.time() + DRAIN_TIMEOUT_SECONDS
    while _queue_depth() and time.time() < deadline:
        time.sleep(3)
    m = control.get_migration(mid) or {}
    # Operations first, Green second: traffic keeps flowing while the report runs, and an order
    # created between the two scans must not look missing (same lesson as compare() in validation).
    ops = list(scan_all(config.OPERATIONS_TABLE))
    green = {i["orderId"]: i for i in scan_all(config.GREEN_TABLE)}

    by_status = Counter(o["status"] for o in ops)
    creates_done = [o for o in ops if o["type"] == "create" and o["status"] == DONE]
    missing = [o["orderId"] for o in creates_done if o["orderId"] not in green]
    create_ops = Counter(i.get("createOp") for i in green.values())
    duplicates = {op: n for op, n in create_ops.items() if op and n > 1}
    during_hold = [o for o in ops if m.get("holdStartedAt") and m.get("cutoverAt")
                   and m["holdStartedAt"] <= o["acceptedAt"] <= m["cutoverAt"]]
    during_migration = [o for o in ops if o["acceptedAt"] >= m.get("startedAt", "9")]
    epochs = Counter(f"{o.get('env', '-')}@{o.get('epoch', '-')}" for o in during_migration if o["status"] == DONE)

    data = {
        "migrationId": mid, "transform": m.get("transform"), "generatedAt": now_iso(),
        "timeline": {k: m.get(k) for k in ("startedAt", "holdStartedAt", "cutoverAt")},
        "writesHeldMs": m.get("writesHeldMs"),
        "queue": {"atHold": m.get("queueAtHold"), "atCutover": m.get("queueAtCutover"),
                  "atReport": _queue_depth()},
        "copy": {k: m.get(k, 0) for k in ("copied", "copySkippedNewer", "synced", "syncStale")},
        "validation": {k: {kk: vv for kk, vv in (m.get(k) or {}).items() if kk != "samples"}
                       for k in ("validation_candidate", "validation_final")},
        "operations": {
            "total": len(ops), "done": by_status.get(DONE, 0), "rejected": by_status.get(REJECTED, 0),
            "stillAccepted": by_status.get(ACCEPTED, 0),
            "acceptedDuringMigration": len(during_migration),
            "acceptedWhileWritesHeld": len(during_hold),
            "acceptedWhileWritesHeldNowDone": sum(o["status"] == DONE for o in during_hold),
            "appliedByEnvironmentAndEpoch": dict(epochs),
        },
        "integrity": {"greenOrders": len(green), "missingCreates": len(missing),
                      "duplicateCreates": sum(n - 1 for n in duplicates.values()),
                      "missingSample": missing[:5], "duplicateSample": list(duplicates)[:5]},
    }
    # Traffic keeps flowing while the report runs, so a few fresh operations are always in flight.
    # An operation accepted before the cutover and still not applied is a real problem.
    cut = m.get("cutoverAt") or "9"
    stranded = [o["operationId"] for o in ops if o["status"] == ACCEPTED and o["acceptedAt"] < cut]
    data["operations"]["strandedFromBeforeCutover"] = len(stranded)
    data["operations"]["inFlightAtReport"] = by_status.get(ACCEPTED, 0) - len(stranded)
    data["verdict"] = "PASS" if not missing and not duplicates and not stranded else "CHECK"

    s3 = config.client("s3")
    base = f"reports/{mid}"
    body = json.dumps(data, indent=2, default=str)
    s3.put_object(Bucket=config.REPORTS_BUCKET, Key=f"{base}.json", Body=body, ContentType="application/json")
    s3.put_object(Bucket=config.REPORTS_BUCKET, Key=f"{base}.html", Body=_html(data, body),
                  ContentType="text/html; charset=utf-8")
    control.set_migration(mid, status="COMPLETED", reportKey=f"{base}.html", verdict=data["verdict"])
    _update_control("SET #p = :done", "#m = :m", {":done": control.COMPLETED, ":m": mid})
    return {**event, "verdict": data["verdict"], "reportKey": f"{base}.html"}


def _ms_between(a, b):
    fa = datetime.fromisoformat(a.replace("Z", "+00:00"))
    fb = datetime.fromisoformat(b.replace("Z", "+00:00"))
    return int((fb - fa).total_seconds() * 1000)


def _html(d, raw):
    o, i = d["operations"], d["integrity"]
    rows = [("Verdict", d["verdict"]), ("Writes held (ms)", d["writesHeldMs"]),
            ("Operations accepted during migration", o["acceptedDuringMigration"]),
            ("Accepted while writes were held", o["acceptedWhileWritesHeld"]),
            ("…of those now applied", o["acceptedWhileWritesHeldNowDone"]),
            ("Accepted before cutover, still not applied", o["strandedFromBeforeCutover"]),
            ("In flight when the report ran", o["inFlightAtReport"]),
            ("Missing orders", i["missingCreates"]), ("Duplicate orders", i["duplicateCreates"]),
            ("Orders in Green", i["greenOrders"])]
    trs = "".join(f"<tr><th>{html.escape(str(k))}</th><td>{html.escape(str(v))}</td></tr>" for k, v in rows)
    return (f"<!doctype html><meta charset=utf-8><title>CloudShift report {d['migrationId']}</title>"
            "<style>body{font:15px system-ui;margin:2rem;max-width:860px}th{text-align:left;padding:4px 16px 4px 0}"
            "pre{background:#f4f4f4;padding:1rem;overflow:auto}</style>"
            f"<h1>CloudShift migration {html.escape(d['migrationId'])}</h1><table>{trs}</table>"
            f"<h2>Raw data</h2><pre>{html.escape(raw)}</pre>")


def _payload(event):
    """Step Functions passes {"action": ..., "input": <state>, ...}; flatten it."""
    return {**event.get("input", {}), **{k: v for k, v in event.items() if k not in ("action", "input")}}


ACTIONS = {"preflight": preflight, "phase": phase, "hold": hold, "cutover": cutover, "abort": abort}


def handler(event, context):
    action = event["action"]
    payload = _payload(event)
    if action == "report":
        return report(payload, context)
    return ACTIONS[action](payload)
