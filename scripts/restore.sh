#!/usr/bin/env bash
# Point-in-time recovery of one table (REL09-BP01). Needs only the AWS CLI and python3 (stdlib).
#   ./scripts/restore.sh cloudshift-orders-v2 2026-11-26T14:27:00Z
#
# 1. Restores <table> as of <timestamp> into a new table <table>-restored.
# 2. Waits until it is ACTIVE.
# 3. Copies every item back into <table> with batch writes. This is a merge: items that exist
#    in the restore overwrite the current version; items created after <timestamp> are kept.
# 4. Prints item counts before/after and the total time, then deletes <table>-restored.
# If the copy fails, <table>-restored is kept so nothing is lost; rerun the copy or delete it by hand.
set -euo pipefail
[[ $# -eq 2 ]] || { echo "usage: $0 <table> <ISO-8601 timestamp, e.g. 2026-11-26T14:27:00Z>" >&2; exit 2; }
TABLE="$1"
AT="$2"
RESTORED="${TABLE}-restored"
START=$(date +%s)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

count() {   # exact item count (Scan COUNT; the CLI sums the pages). DescribeTable ItemCount lags ~6 h.
  aws dynamodb scan --table-name "$1" --select COUNT --query Count --output text
}

echo "== $TABLE: items before restore: $(count "$TABLE")"

echo "== restoring $TABLE as of $AT into $RESTORED"
aws dynamodb restore-table-to-point-in-time \
  --source-table-name "$TABLE" --target-table-name "$RESTORED" \
  --restore-date-time "$AT" --billing-mode-override PAY_PER_REQUEST \
  --query 'TableDescription.TableStatus' --output text

# The CLI waiter gives up after ~8 minutes; restores can take longer, so poll ourselves.
while true; do
  STATUS=$(aws dynamodb describe-table --table-name "$RESTORED" --query 'Table.TableStatus' --output text)
  [[ "$STATUS" == "ACTIVE" ]] && break
  echo "   $(date +%T) $RESTORED is $STATUS"
  sleep 15
done
echo "== $RESTORED is ACTIVE after $(( $(date +%s) - START )) s, items: $(count "$RESTORED")"

echo "== copying items from $RESTORED back into $TABLE"
TOKEN=""
COPIED=0
while true; do
  PAGE="$WORK/page.json"
  if [[ -z "$TOKEN" ]]; then
    aws dynamodb scan --table-name "$RESTORED" --max-items 1000 --output json > "$PAGE"
  else
    aws dynamodb scan --table-name "$RESTORED" --max-items 1000 --starting-token "$TOKEN" --output json > "$PAGE"
  fi
  # Split the page into batch-write-item request files of 25 puts each (DynamoDB JSON passes through as-is).
  rm -f "$WORK"/batch-*.json
  N=$(python3 -I - "$PAGE" "$TABLE" "$WORK" <<'PY'
import json, sys
page, table, work = sys.argv[1:4]
items = json.load(open(page)).get("Items", [])
for i in range(0, len(items), 25):
    req = {table: [{"PutRequest": {"Item": it}} for it in items[i:i + 25]]}
    json.dump(req, open(f"{work}/batch-{i // 25:05d}.json", "w"))
print(len(items))
PY
)
  for BATCH in "$WORK"/batch-*.json; do
    [[ -e "$BATCH" ]] || continue
    for ATTEMPT in 1 2 3 4 5 6 7 8; do
      aws dynamodb batch-write-item --request-items "file://$BATCH" --output json > "$WORK/out.json"
      LEFT=$(python3 -I - "$WORK/out.json" "$BATCH" <<'PY'
import json, sys
out, batch = sys.argv[1:3]
left = json.load(open(out)).get("UnprocessedItems") or {}
if left:
    json.dump(left, open(batch, "w"))
print(sum(len(v) for v in left.values()))
PY
)
      [[ "$LEFT" == "0" ]] && break
      [[ $ATTEMPT -eq 8 ]] && { echo "!! $LEFT items still unprocessed; $RESTORED is kept for a retry" >&2; exit 1; }
      sleep $(( ATTEMPT * 2 ))
    done
  done
  COPIED=$(( COPIED + N ))
  echo "   copied $COPIED"
  TOKEN=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1])).get("NextToken", ""))' "$PAGE")
  [[ -z "$TOKEN" ]] && break
done

echo "== $TABLE: items after restore: $(count "$TABLE") (copied $COPIED)"
echo "== total restore time: $(( $(date +%s) - START )) s"

echo "== deleting $RESTORED"
aws dynamodb update-table --table-name "$RESTORED" --no-deletion-protection-enabled \
  --query 'TableDescription.TableStatus' --output text
aws dynamodb wait table-exists --table-name "$RESTORED"
aws dynamodb delete-table --table-name "$RESTORED" --query 'TableDescription.TableStatus' --output text
aws dynamodb wait table-not-exists --table-name "$RESTORED"
echo "== done"
