"""End-to-end migration with interleaved traffic, copy, stream sync and redeliveries."""
import json
from collections import Counter

import boto3
import pytest

import handlers_writer
from cloudshift import config, control
from cloudshift.copy import scan_all
from cloudshift.models import BLUE, GREEN, business
from sim import Lab, http


@pytest.fixture(autouse=True)
def fast_release(monkeypatch):
    monkeypatch.setattr(handlers_writer, "HELD_VISIBILITY_SECONDS", 0)


def start(lab, transform="v2", seed=300):
    assert http("POST", "/demo/seed", {"count": seed, "customers": 12})[0] == 200
    lab.traffic(60)
    lab.drain_queue()
    return lab.step("preflight", {"migrationId": "m-test", "transform": transform})


def copy_under_load(lab, state):
    def between_pages():
        lab.traffic(3)
        lab.drain_queue(max_batches=1, redeliver=0.2)     # some messages are delivered twice
        lab.drain_stream(limit=5)                           # sync lags behind on purpose
    lab.copy_segments(state, between_pages)


def client_side_check(lab):
    """What a client can prove through the public API alone."""
    seen = Counter()
    for cid in lab.customers:
        code, body = http("GET", f"/customers/{cid}/orders")
        assert code == 200
        seen.update(o["orderId"] for o in body["orders"])
    mine = {o for o in lab.created if o not in lab.deleted}
    missing = [o for o in mine if seen[o] == 0]
    duplicated = [o for o, n in seen.items() if n > 1]
    resurrected = [o for o in lab.deleted if seen[o]]
    return missing, duplicated, resurrected, body["env"]


def test_migration_under_load_loses_nothing_and_duplicates_nothing(aws):
    lab = Lab(aws)
    state = start(lab)
    copy_under_load(lab, state)
    state = lab.step("phase", state, phase="VALIDATING")

    lab.traffic(20); lab.drain_queue(); lab.drain_stream(limit=3)
    state = lab.validate("candidate", state)
    assert state["ok"], state["reasons"]

    state = lab.step("hold", state)
    epoch_at_hold = control.get()["epoch"]
    lab.queue_enabled = False                               # PauseQueueConsumer

    lab.traffic(25)                                          # users keep ordering during the hold
    assert all(code in (200, 202) for code in lab.statuses[-25:])
    held = lab.queue_depth()
    assert held > 0

    lab.drain_stream()                                       # LetStreamDrain (+ reconcile covers the rest)
    state = lab.validate("final", state)
    assert state["ok"], state["reasons"]

    state = lab.step("cutover", state)
    assert control.get()["active"] == GREEN and control.get()["epoch"] == epoch_at_hold + 1
    lab.queue_enabled = True                                 # ResumeQueueConsumer
    lab.drain_queue(redeliver=0.2)
    lab.drain_queue()
    lab.traffic(30); lab.drain_queue(redeliver=0.2); lab.drain_queue()

    report = lab.step("report", state)
    assert report["verdict"] == "PASS"
    data = json.loads(boto3.client("s3").get_object(Bucket="t-reports", Key="reports/m-test.json")["Body"].read())
    assert data["integrity"]["missingCreates"] == 0
    assert data["integrity"]["duplicateCreates"] == 0
    assert data["operations"]["stillAccepted"] == 0
    assert data["operations"]["strandedFromBeforeCutover"] == 0
    assert set(data["operations"]["appliedByEnvironmentAndEpoch"]) <= {"blue@1", "green@3"}   # nothing at the hold epoch
    assert data["operations"]["acceptedWhileWritesHeld"] >= held
    assert data["operations"]["acceptedWhileWritesHeldNowDone"] == data["operations"]["acceptedWhileWritesHeld"]

    missing, duplicated, resurrected, env = client_side_check(lab)
    assert env == GREEN and missing == [] and duplicated == [] and resurrected == []

    # nothing written after the hold went to Blue
    blue_after = [i for i in scan_all(config.BLUE_TABLE) if i["updatedAt"] > data["timeline"]["holdStartedAt"]]
    assert blue_after == []
    # every accepted operation was applied exactly once (or rejected), none left behind
    ops = {o["operationId"]: o for o in scan_all(config.OPERATIONS_TABLE)}
    assert all(ops[o]["status"] in ("DONE", "REJECTED") for o in lab.accepted_ops)
    print("\nLOCAL RUN:", json.dumps({"seeded": 300, "client_ops_accepted": len(set(lab.accepted_ops)),
                                       "accepted_while_held": data["operations"]["acceptedWhileWritesHeld"],
                                       "copy": data["copy"], "final": data["validation"]["validation_final"],
                                       "integrity": data["integrity"]}, default=str))


def test_broken_transformation_is_refused_and_users_stay_on_blue(aws):
    lab = Lab(aws)
    state = start(lab, transform="v2-broken")
    copy_under_load(lab, state)
    state = lab.validate("candidate", state)
    assert not state["ok"]
    assert "differ in content" in state["reasons"][0]
    out = lab.step("abort", state)
    assert out["aborted"]
    ctl = control.get()
    assert ctl["active"] == BLUE and ctl["writes"] == "OPEN" and ctl["phase"] == "ABORTED"
    mig = control.get_migration("m-test")
    sample = mig["validation_candidate"]["samples"][0]
    assert sample["blue"]["totalCents"] != sample["green"]["totalCents"]
    lab.traffic(10); lab.drain_queue()                      # the shop keeps working on Blue
    assert all(o["status"] in ("DONE", "REJECTED") for o in scan_all(config.OPERATIONS_TABLE))


def test_stream_gap_blocks_cutover(aws):
    lab = Lab(aws)
    state = start(lab)
    lab.copy_segments(state)
    boto3.client("sqs").send_message(QueueUrl=aws["dlq"], MessageBody="{}")   # a lost stream record
    state = lab.validate("candidate", state)
    assert not state["ok"] and any("gap" in r for r in state["reasons"])


def test_failure_during_hold_reopens_blue_and_queued_writes_land_there(aws):
    lab = Lab(aws)
    state = start(lab)
    lab.copy_segments(state)
    state = lab.step("hold", state)
    lab.queue_enabled = False
    lab.traffic(15)
    out = lab.step("abort", {**state, "error": {"Error": "simulated"}})
    assert out["aborted"]
    ctl = control.get()
    assert ctl["active"] == BLUE and ctl["writes"] == "OPEN"
    lab.queue_enabled = True
    lab.drain_queue(); lab.drain_queue()
    missing, duplicated, resurrected, env = client_side_check(lab)
    assert env == BLUE and missing == [] and duplicated == []


def test_no_switch_back_after_cutover(aws):
    lab = Lab(aws)
    state = start(lab)
    lab.copy_segments(state)
    lab.drain_stream()
    state = lab.validate("candidate", state)
    state = lab.step("hold", state)
    state = lab.validate("final", state)
    state = lab.step("cutover", state)
    out = lab.step("abort", {**state, "error": "report failed"})
    assert out["aborted"] is False and control.get()["active"] == GREEN


def test_green_matches_blue_exactly_at_cutover(aws):
    lab = Lab(aws)
    state = start(lab)
    copy_under_load(lab, state)
    state = lab.validate("candidate", state)
    state = lab.step("hold", state)
    lab.queue_enabled = False
    state = lab.validate("final", state)                    # no stream drain: reconcile must close the gap
    assert state["ok"], state["reasons"]
    blue = {i["orderId"]: business(BLUE, i) for i in scan_all(config.BLUE_TABLE)}
    green = {i["orderId"]: business(GREEN, i) for i in scan_all(config.GREEN_TABLE)}
    assert blue == green


def test_write_between_the_two_validation_scans_is_lag_not_a_failure(aws, monkeypatch):
    """Regression: a change landing between the Green scan and the Blue scan must look like lag."""
    import handlers_validate
    lab = Lab(aws)
    state = start(lab, seed=40)
    lab.copy_segments(state)
    lab.drain_stream()
    real_scan, calls = handlers_validate.scan_all, {"n": 0}

    def scan_with_traffic(name, *a, **kw):
        calls["n"] += 1
        if calls["n"] == 2:          # between the two scans users change orders, and sync keeps up
            lab.traffic(15); lab.drain_queue(); lab.drain_stream()
        return real_scan(name, *a, **kw)

    monkeypatch.setattr(handlers_validate, "scan_all", scan_with_traffic)
    out = lab.validate("candidate", state)
    assert out["ok"], out["reasons"]
    assert out["validation_candidate"]["lagging"] > 0


def test_hard_delete_in_blue_during_migration_becomes_a_tombstone_not_a_failure(aws):
    lab = Lab(aws)
    state = start(lab, seed=30)
    lab.copy_segments(state)
    victim = next(iter(scan_all(config.BLUE_TABLE)))
    config.table(config.BLUE_TABLE).delete_item(Key={"orderId": victim["orderId"]})
    lab.drain_stream()
    state = lab.validate("candidate", state)
    assert state["ok"], state["reasons"]
    assert state["validation_candidate"]["tombstonesForHardDeletes"] == 1
    late_copy = lab.validate("final", lab.step("hold", state))      # a stale copy must not resurrect it
    assert late_copy["ok"]
    g = config.table(config.GREEN_TABLE).get_item(
        Key={"PK": f"CUSTOMER#{victim['customerId']}", "SK": f"ORDER#{victim['orderId']}"})["Item"]
    assert g["deleted"] is True
