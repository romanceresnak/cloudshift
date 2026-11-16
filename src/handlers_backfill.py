"""Copy one segment of Blue into Green. Step Functions runs the segments in parallel (Map state)
and calls this function again with `startKey` until the segment reports `done`.
Only counts and a resume key go back to Step Functions, never the orders themselves."""
from cloudshift import config, control
from cloudshift.copy import versioned_put
from cloudshift.models import transform_v1_to_v2

PAGE_LIMIT = 200
TIME_BUDGET_MS = 30_000


def handler(event, context):
    migration_id = event["migrationId"]
    ctl = control.get(consistent=True)
    if ctl.get("migrationId") != migration_id or ctl["phase"] not in control.SYNC_PHASES:
        raise RuntimeError(f"migration {migration_id} is not running (phase {ctl['phase']})")
    transform = ctl.get("transform", "v2")

    kwargs = {"ConsistentRead": True, "Limit": PAGE_LIMIT,
              "Segment": event["segment"], "TotalSegments": event["totalSegments"]}
    if event.get("startKey"):
        kwargs["ExclusiveStartKey"] = event["startKey"]
    blue = config.table(config.BLUE_TABLE)
    copied = skipped = 0
    while True:
        page = blue.scan(**kwargs)
        for item in page.get("Items", []):
            if versioned_put(transform_v1_to_v2(item, transform)):
                copied += 1
            else:
                skipped += 1     # Green already has this version or a newer one from the stream
        last = page.get("LastEvaluatedKey")
        if not last or _out_of_time(context):
            break
        kwargs["ExclusiveStartKey"] = last
    control.add_counters(migration_id, copied=copied, copySkippedNewer=skipped)
    return {"migrationId": migration_id, "segment": event["segment"],
            "totalSegments": event["totalSegments"], "startKey": last, "done": last is None}


def _out_of_time(context):
    return context is not None and context.get_remaining_time_in_millis() < TIME_BUDGET_MS
