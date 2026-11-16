"""Writing into Green: the copy job and the stream sync share one rule, "the newer version wins"."""
from . import config


def versioned_put(item):
    """Put a Green item unless Green already holds the same or a newer version of it.

    The copy job and the stream sync race each other. The copy may read version 6 of an
    order from Blue while the stream is already delivering version 7. Whichever arrives
    second loses if it is older, so the order of arrival does not matter.

    Returns True if the item was written, False if Green already had it or something newer.
    """
    try:
        config.table(config.GREEN_TABLE).put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(PK) OR #v < :v",
            ExpressionAttributeNames={"#v": "version"},
            ExpressionAttributeValues={":v": int(item["version"])},
        )
        return True
    except config.ddb().meta.client.exceptions.ConditionalCheckFailedException:
        return False


def scan_all(table_name, segment=None, total_segments=None):
    """Strongly consistent full scan. Fine for the demo dataset; see README for large tables."""
    kwargs = {"ConsistentRead": True}
    if segment is not None:
        kwargs.update(Segment=segment, TotalSegments=total_segments)
    t = config.table(table_name)
    while True:
        page = t.scan(**kwargs)
        yield from page.get("Items", [])
        if "LastEvaluatedKey" not in page:
            return
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
