"""The two data models, the transformation between them, and the business view used to compare them.

V1 (Blue)                               V2 (Green)
-------------------------------------   --------------------------------------------
PK  orderId                             PK  CUSTOMER#<customerId>
                                        SK  ORDER#<orderId>
total  Number (49.90)                   totalCents  Number (4990)
items  [{sku, qty, price}]              lines  [{sku, qty, unitCents}]
"list my orders" = Scan + filter        "list my orders" = Query on one partition

Both carry the same bookkeeping attributes: version, deleted, createOp, createdAt, updatedAt.
"""
from decimal import Decimal, ROUND_HALF_UP

BLUE, GREEN = "blue", "green"
TRANSFORM_OK, TRANSFORM_BROKEN = "v2", "v2-broken"

_BOOKKEEPING = ("version", "deleted", "createOp", "createdAt", "updatedAt")


def to_cents(amount) -> int:
    return int((Decimal(str(amount)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def from_cents(cents) -> Decimal:
    return (Decimal(int(cents)) / 100).quantize(Decimal("0.01"))


# ---------------------------------------------------------------- keys

def key(env, customer_id, order_id):
    if env == BLUE:
        return {"orderId": order_id}
    return {"PK": f"CUSTOMER#{customer_id}", "SK": f"ORDER#{order_id}"}


def pk_attr(env):
    return "orderId" if env == BLUE else "PK"


# ---------------------------------------------------------------- new items

def new_item(env, *, order_id, customer_id, items, op_id, now):
    """A brand-new order (version 1) in the storage format of `env`.

    `items` is the API format: [{"sku": str, "qty": int, "price": "12.50"}].
    """
    if env == BLUE:
        lines = [{"sku": i["sku"], "qty": int(i["qty"]), "price": Decimal(str(i["price"]))} for i in items]
        total = sum((l["price"] * l["qty"] for l in lines), Decimal("0"))
        body = {"orderId": order_id, "customerId": customer_id, "items": lines, "total": total}
    else:
        lines = [{"sku": i["sku"], "qty": int(i["qty"]), "unitCents": to_cents(i["price"])} for i in items]
        body = {**key(GREEN, customer_id, order_id), "orderId": order_id, "customerId": customer_id,
                "lines": lines, "totalCents": sum(l["unitCents"] * l["qty"] for l in lines), "schema": 2}
    return {**body, "status": "CREATED", "version": 1, "deleted": False,
            "createOp": op_id, "createdAt": now, "updatedAt": now}


# ---------------------------------------------------------------- transformation

def transform_v1_to_v2(v1, mode=TRANSFORM_OK):
    """Blue item -> Green item. `v2-broken` simulates a real-looking bug: it drops the cents."""
    if mode == TRANSFORM_BROKEN:
        cents = lambda amount: int(Decimal(str(amount))) * 100          # noqa: E731  (the bug)
    else:
        cents = to_cents
    lines = [{"sku": i["sku"], "qty": int(i["qty"]), "unitCents": cents(i["price"])} for i in v1.get("items", [])]
    out = {**key(GREEN, v1["customerId"], v1["orderId"]), "orderId": v1["orderId"],
           "customerId": v1["customerId"], "status": v1["status"], "lines": lines,
           "totalCents": cents(v1["total"]), "schema": 2}
    for attr in _BOOKKEEPING:
        if attr in v1:
            out[attr] = v1[attr]
    return out


def tombstone_v2(old_v1):
    """A hard delete in Blue becomes a tombstone in Green, one version above the deleted item,
    so that a late copy of the old item can never bring it back."""
    t = transform_v1_to_v2(old_v1)
    t["version"] = int(old_v1["version"]) + 1
    t["deleted"] = True
    return t


# ---------------------------------------------------------------- business view

def business(env, item):
    """Normalized business meaning of an item, independent of the storage model.
    Validation compares these, not raw items and not row counts."""
    if item is None:
        return None
    if env == BLUE:
        lines = [(l["sku"], int(l["qty"]), to_cents(l["price"])) for l in item.get("items", [])]
        total = to_cents(item["total"])
    else:
        lines = [(l["sku"], int(l["qty"]), int(l["unitCents"])) for l in item.get("lines", [])]
        total = int(item["totalCents"])
    return {
        "orderId": item["orderId"], "customerId": item["customerId"], "status": item["status"],
        "lines": sorted(lines), "totalCents": total, "version": int(item["version"]),
        "deleted": bool(item.get("deleted", False)), "createOp": item.get("createOp"),
        "createdAt": item.get("createdAt"), "updatedAt": item.get("updatedAt"),
    }


def api_view(env, item):
    """What the HTTP API returns. Identical for Blue and Green, so clients never see the migration."""
    b = business(env, item)
    return {
        "orderId": b["orderId"], "customerId": b["customerId"], "status": b["status"],
        "items": [{"sku": s, "qty": q, "price": str(from_cents(c))} for s, q, c in b["lines"]],
        "total": str(from_cents(b["totalCents"])), "version": b["version"],
        "createdAt": b["createdAt"], "updatedAt": b["updatedAt"],
    }
