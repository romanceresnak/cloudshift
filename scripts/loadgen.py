#!/usr/bin/env python3
"""Independent client for CloudShift. Standard library only, runs in AWS CloudShell.

Sends orders and status changes at a fixed rate through the public API, remembers every
operation and order it created, waits until all operations are applied, and then checks
through the same public API that every order exists exactly once.

The system's own report audits itself. This script is the outside witness.

    python3 scripts/loadgen.py --url https://abc.execute-api.eu-west-1.amazonaws.com --seconds 240 --rate 10
"""
import argparse
import json
import random
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor


def call(base, method, path, body=None, timeout=10):
    req = urllib.request.Request(base.rstrip("/") + path, method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"content-type": "application/json"})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"{}"), (time.perf_counter() - t0) * 1000
    except urllib.error.HTTPError as e:
        return e.code, {}, (time.perf_counter() - t0) * 1000
    except Exception:
        return 0, {}, (time.perf_counter() - t0) * 1000


def pct(values, p, digits=1):
    if not values:
        return None
    s = sorted(values)
    return round(s[min(len(s) - 1, int(len(s) * p))], digits)


class Client:
    def __init__(self, base, customers):
        self.base, self.customers = base, customers
        self.lock = threading.Lock()
        self.orders = {}             # orderId -> {"cid", "deleted"}
        self.ops = {}                # operationId -> {"sent": t, "accepted": bool}
        self.codes = Counter()
        self.accept_ms = []
        self.timeline = []           # (t, code, ms) for the article's chart

    def one(self):
        op_id = str(uuid.uuid4())
        with self.lock:
            live = [(o, v["cid"]) for o, v in self.orders.items() if not v["deleted"]]
        r = random.random()
        if len(live) < 10 or r < 0.6:
            cid = random.choice(self.customers)
            method, path = "POST", f"/customers/{cid}/orders"
            body = {"operationId": op_id, "items": [{"sku": f"sku-{random.randint(1, 40)}",
                    "qty": random.randint(1, 3), "price": f"{random.uniform(1, 90):.2f}"}]}
        else:
            oid, cid = random.choice(live)
            path = f"/customers/{cid}/orders/{oid}"
            if r < 0.97:
                method, body = "PATCH", {"operationId": op_id, "status": random.choice(["PAID", "SHIPPED"])}
            else:
                method, body = "DELETE", {"operationId": op_id}
        sent = time.time()
        code, resp, ms = call(self.base, method, path, body)
        with self.lock:
            self.codes[code] += 1
            self.accept_ms.append(ms)
            self.timeline.append((round(sent, 3), code, round(ms, 1)))
            self.ops[op_id] = {"sent": sent, "accepted": code in (200, 202)}
            if code in (200, 202):
                if method == "POST":
                    self.orders[resp["orderId"]] = {"cid": cid, "deleted": False}
                elif method == "DELETE":
                    self.orders[oid]["deleted"] = True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--seconds", type=int, default=180)
    ap.add_argument("--rate", type=float, default=10, help="operations per second")
    ap.add_argument("--customers", type=int, default=20)
    ap.add_argument("--out", default="loadgen-result.json")
    a = ap.parse_args()

    c = Client(a.url, [f"c-{i:03d}" for i in range(a.customers)])
    pool = ThreadPoolExecutor(max_workers=32)
    end = time.time() + a.seconds
    n = 0
    print(f"sending {a.rate}/s for {a.seconds}s to {a.url}", file=sys.stderr)
    while time.time() < end:
        pool.submit(c.one)
        n += 1
        time.sleep(max(0, (n / a.rate) - (a.seconds - (end - time.time()))))
        if n % int(a.rate * 10) == 0:
            print(f"  {n} sent, codes {dict(c.codes)}", file=sys.stderr)
    pool.shutdown(wait=True)

    # wait until every accepted operation is applied, and measure accept -> applied
    print("waiting for all accepted operations to be applied…", file=sys.stderr)
    applied_s, pending = [], {k for k, v in c.ops.items() if v["accepted"]}
    deadline = time.time() + 300
    status = Counter()
    from datetime import datetime

    def check(op_id):
        return op_id, call(a.url, "GET", f"/operations/{op_id}")[1]

    with ThreadPoolExecutor(max_workers=16) as checker:
        while pending and time.time() < deadline:
            for op_id, r in checker.map(check, list(pending)):
                if r.get("status") in ("DONE", "REJECTED"):
                    pending.discard(op_id)
                    status[r["status"]] += 1
                    if r.get("doneAt"):
                        t = datetime.fromisoformat(r["doneAt"].replace("Z", "+00:00")).timestamp()
                        applied_s.append(t - c.ops[op_id]["sent"])
            if pending:
                time.sleep(2)

    # verify every order through the public API
    seen, env = Counter(), None
    for cid in c.customers:
        code, r, _ = call(a.url, "GET", f"/customers/{cid}/orders", timeout=30)
        env = r.get("env", env)
        seen.update(o["orderId"] for o in r.get("orders", []))
    alive = [o for o, v in c.orders.items() if not v["deleted"]]
    deleted = [o for o, v in c.orders.items() if v["deleted"]]
    result = {
        "url": a.url, "seconds": a.seconds, "rate": a.rate,
        "sent": sum(c.codes.values()), "httpCodes": {str(k): v for k, v in c.codes.items()},
        "accepted": sum(v["accepted"] for v in c.ops.values()),
        "acceptMs": {"p50": pct(c.accept_ms, .5), "p95": pct(c.accept_ms, .95), "max": pct(c.accept_ms, 1)},
        "acceptToAppliedS": {"p50": pct(applied_s, .5, 2), "p95": pct(applied_s, .95, 2), "max": pct(applied_s, 1, 2)},
        "operations": {"done": status["DONE"], "rejected": status["REJECTED"], "neverApplied": len(pending)},
        "orders": {"envAtCheck": env, "createdByClient": len(c.orders), "alive": len(alive),
                   "missing": sum(1 for o in alive if seen[o] == 0),
                   "duplicated": sum(seen[o] - 1 for o in alive if seen[o] > 1),
                   "deletedButVisible": sum(1 for o in deleted if seen[o])},
        "timeline": c.timeline,
    }
    with open(a.out, "w") as f:
        json.dump(result, f, indent=1)
    print(json.dumps({k: v for k, v in result.items() if k != "timeline"}, indent=2))


if __name__ == "__main__":
    main()
