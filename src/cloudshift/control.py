"""The control record: one DynamoDB item that says which environment is authoritative.

    pk        "ACTIVE"
    active    "blue" | "green"         where reads and writes go
    epoch     int                      bumped on every change of write authority
    writes    "OPEN" | "HELD"          HELD = API still accepts, nothing is committed
    phase     IDLE | SYNCING | VALIDATING | HOLD | CUTOVER | COMPLETED | ABORTED

Every write to an orders table is a transaction that also checks
`epoch = <epoch the writer read> AND writes = OPEN` on this item. Bumping the epoch
therefore invalidates every write that is already running, not only the ones that start later.
"""
import json
import time
from decimal import Decimal

from . import config
from .models import BLUE

CONTROL_PK = "ACTIVE"
OPEN, HELD = "OPEN", "HELD"
IDLE, SYNCING, VALIDATING, HOLD, CUTOVER, COMPLETED, ABORTED = (
    "IDLE", "SYNCING", "VALIDATING", "HOLD", "CUTOVER", "COMPLETED", "ABORTED")
RUNNING_PHASES = {SYNCING, VALIDATING, HOLD, CUTOVER}
# Stream changes are applied to Green only while a migration is preparing Green.
SYNC_PHASES = {SYNCING, VALIDATING, HOLD}

DEFAULT = {"pk": CONTROL_PK, "active": BLUE, "epoch": 1, "writes": OPEN, "phase": IDLE}

_cache = {"at": 0.0, "item": None}
READ_CACHE_SECONDS = 1.0


def _plain(value):
    """DynamoDB numbers come back as Decimal; turn them into int/float all the way down."""
    if isinstance(value, Decimal):
        return int(value) if value == int(value) else float(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value


def get(consistent=True):
    """Strongly consistent read. Writers, sync and workflow steps always use this."""
    item = config.table(config.CONTROL_TABLE).get_item(
        Key={"pk": CONTROL_PK}, ConsistentRead=consistent).get("Item")
    if item is None:
        ensure()
        return dict(DEFAULT)
    return _plain(item)


def get_cached():
    """Read path only: a stale answer for up to a second is harmless, because the old
    environment is frozen and identical to the new one at the moment of cutover."""
    now = time.monotonic()
    if _cache["item"] is None or now - _cache["at"] > READ_CACHE_SECONDS:
        _cache["item"], _cache["at"] = get(consistent=True), now
    return _cache["item"]


def ensure():
    try:
        config.table(config.CONTROL_TABLE).put_item(
            Item=dict(DEFAULT), ConditionExpression="attribute_not_exists(pk)")
    except config.ddb().meta.client.exceptions.ConditionalCheckFailedException:
        pass


def fence_check(ctl):
    """The ConditionCheck that every order write carries inside its transaction."""
    return {"ConditionCheck": {
        "TableName": config.CONTROL_TABLE,
        "Key": {"pk": CONTROL_PK},
        "ConditionExpression": "#e = :e AND #w = :open",
        "ExpressionAttributeNames": {"#e": "epoch", "#w": "writes"},
        "ExpressionAttributeValues": {":e": ctl["epoch"], ":open": OPEN},
    }}


# ---------------------------------------------------------------- migration progress

def migration_key(migration_id):
    return {"pk": f"MIGRATION#{migration_id}"}


def add_counters(migration_id, **counters):
    """Best-effort progress counters for the dashboard. Not used for any decision."""
    counters = {k: v for k, v in counters.items() if v}
    if not migration_id or not counters:
        return
    names = {f"#c{i}": k for i, k in enumerate(counters)}
    values = {f":c{i}": v for i, v in enumerate(counters.values())}
    config.table(config.CONTROL_TABLE).update_item(
        Key=migration_key(migration_id),
        UpdateExpression="ADD " + ", ".join(f"#c{i} :c{i}" for i in range(len(counters))),
        ExpressionAttributeNames=names, ExpressionAttributeValues=values)


def ddb_safe(value):
    """DynamoDB wants Decimal instead of float and lists instead of tuples."""
    def default(o):
        if isinstance(o, Decimal):
            return int(o) if o == int(o) else float(o)
        return str(o)
    return json.loads(json.dumps(value, default=default), parse_float=Decimal)


def set_migration(migration_id, **attrs):
    attrs = ddb_safe(attrs)
    names = {f"#a{i}": k for i, k in enumerate(attrs)}
    values = {f":a{i}": v for i, v in enumerate(attrs.values())}
    config.table(config.CONTROL_TABLE).update_item(
        Key=migration_key(migration_id),
        UpdateExpression="SET " + ", ".join(f"#a{i} = :a{i}" for i in range(len(attrs))),
        ExpressionAttributeNames=names, ExpressionAttributeValues=values)


def get_migration(migration_id):
    if not migration_id:
        return None
    item = config.table(config.CONTROL_TABLE).get_item(
        Key=migration_key(migration_id), ConsistentRead=True).get("Item")
    return _plain(item) if item else None
