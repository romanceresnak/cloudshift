#!/usr/bin/env python3
"""Turn one results/<run> folder into the numbers the article needs, as Markdown."""
import json
import os
import sys
from datetime import datetime


def load(run, name):
    p = os.path.join(run, name)
    return json.load(open(p)) if os.path.exists(p) else None


def main(run):
    lg, rep, hist = load(run, "loadgen-summary.json"), load(run, "report.json"), load(run, "execution-history.json")
    out = [f"# CloudShift run `{os.path.basename(run)}`", ""]
    if lg:
        o = lg["orders"]
        out += ["## Client (outside witness)", "",
                f"| Metric | Value |", "|---|---|",
                f"| Operations sent | {lg['sent']} |",
                f"| HTTP codes | {lg['httpCodes']} |",
                f"| Accepted (2xx) | {lg['accepted']} |",
                f"| Accept latency p50 / p95 / max (ms) | {lg['acceptMs']['p50']} / {lg['acceptMs']['p95']} / {lg['acceptMs']['max']} |",
                f"| Accepted → applied p50 / p95 / max (s) | {lg['acceptToAppliedS']['p50']} / {lg['acceptToAppliedS']['p95']} / {lg['acceptToAppliedS']['max']} |",
                f"| Operations never applied | {lg['operations']['neverApplied']} |",
                f"| Orders created by client / alive | {o['createdByClient']} / {o['alive']} |",
                f"| Missing / duplicated / deleted-but-visible | {o['missing']} / {o['duplicated']} / {o['deletedButVisible']} |",
                f"| Environment at final check | {o['envAtCheck']} |", ""]
    if rep:
        op, i, q = rep["operations"], rep["integrity"], rep["queue"]
        out += ["## System report", "",
                "| Metric | Value |", "|---|---|",
                f"| Verdict | {rep['verdict']} |",
                f"| Writes held (ms) | {rep['writesHeldMs']} |",
                f"| Queue at hold / at cutover | {q['atHold']} / {q['atCutover']} |",
                f"| Accepted during migration | {op['acceptedDuringMigration']} |",
                f"| Accepted while writes held / now applied | {op['acceptedWhileWritesHeld']} / {op['acceptedWhileWritesHeldNowDone']} |",
                f"| Copy: copied / skipped (Green already newer) | {rep['copy']['copied']} / {rep['copy']['copySkippedNewer']} |",
                f"| Sync: applied / stale (Green already had it) | {rep['copy']['synced']} / {rep['copy']['syncStale']} |",
                f"| Accepted before cutover but never applied | {op.get('strandedFromBeforeCutover')} |",
                f"| Missing / duplicate orders | {i['missingCreates']} / {i['duplicateCreates']} |",
                f"| Applied by environment@epoch | {op['appliedByEnvironmentAndEpoch']} |", ""]
        for k in ("validation_candidate", "validation_final"):
            v = rep["validation"].get(k) or {}
            out.append(f"- **{k}**: ok={v.get('ok')}, matching={v.get('matching')}, lagging={v.get('lagging')}, "
                       f"contentMismatch={v.get('contentMismatch')}, reconciled={v.get('reconciled', '-')}, "
                       f"probes={v.get('probes', '-')}")
        out.append("")
    if hist:
        events = hist.get("events", [])
        entered = [(e["timestamp"], e["stateEnteredEventDetails"]["name"]) for e in events
                   if e.get("type", "").endswith("StateEntered")]
        if entered:
            t0 = datetime.fromisoformat(str(entered[0][0]))
            out += ["## Step Functions timeline", "", "| t (s) | State |", "|---|---|"]
            seen = set()
            for ts, name in entered:
                if name in seen and name in ("CopySegment", "SegmentDone?"):
                    continue
                seen.add(name)
                out.append(f"| {(datetime.fromisoformat(str(ts)) - t0).total_seconds():.1f} | {name} |")
    print("\n".join(out))


if __name__ == "__main__":
    main(sys.argv[1])
