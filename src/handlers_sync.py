"""DynamoDB Streams (Blue) -> Green, while a migration is preparing Green.

Started before the copy job, so changes made during the copy are not lost.
Every record goes through the same versioned put as the copy job. Records that fail
repeatedly or get too old end up in the sync DLQ; final validation refuses to cut over
while that queue is not empty, because it means Green may have a gap.
"""
import json
import logging

from boto3.dynamodb.types import TypeDeserializer

from cloudshift import control
from cloudshift.copy import versioned_put
from cloudshift.models import tombstone_v2, transform_v1_to_v2

log = logging.getLogger()
log.setLevel(logging.INFO)
_des = TypeDeserializer()


def _image(raw):
    return {k: _des.deserialize(v) for k, v in raw.items()}


def handler(event, context):
    ctl = control.get(consistent=True)
    if ctl["phase"] not in control.SYNC_PHASES:
        return {"batchItemFailures": []}           # no migration is preparing Green
    transform = ctl.get("transform", "v2")
    applied = stale = 0
    for record in event.get("Records", []):
        try:
            ddb = record["dynamodb"]
            if record["eventName"] == "REMOVE":
                item = tombstone_v2(_image(ddb["OldImage"]))
            else:
                item = transform_v1_to_v2(_image(ddb["NewImage"]), transform)
            if versioned_put(item):
                applied += 1
            else:
                stale += 1
        except Exception:
            log.exception("sync failed at %s", record["dynamodb"].get("SequenceNumber"))
            control.add_counters(ctl.get("migrationId"), synced=applied, syncStale=stale)
            return {"batchItemFailures": [{"itemIdentifier": record["dynamodb"]["SequenceNumber"]}]}
    control.add_counters(ctl.get("migrationId"), synced=applied, syncStale=stale)
    log.info(json.dumps({"migration": ctl.get("migrationId"), "applied": applied, "stale": stale}))
    return {"batchItemFailures": []}
