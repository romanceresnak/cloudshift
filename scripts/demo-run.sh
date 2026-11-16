#!/usr/bin/env bash
# One measured run: reset, seed, start traffic, migrate in the middle of it, collect everything.
#   ./scripts/demo-run.sh            # correct transformation
#   ./scripts/demo-run.sh v2-broken  # the migration must be refused
set -euo pipefail
cd "$(dirname "$0")/.."
TRANSFORM="${1:-v2}"
STACK="${STACK:-cloudshift}"
SEED="${SEED:-2000}"
RATE="${RATE:-10}"
SECONDS_OF_LOAD="${SECONDS_OF_LOAD:-240}"
URL=$(aws cloudformation describe-stacks --stack-name "$STACK" \
      --query "Stacks[0].Outputs[?OutputKey=='AppUrl'].OutputValue" --output text)
URL="${URL%/}"
RUN="results/$(date -u +%Y%m%dT%H%M%SZ)-$TRANSFORM"
mkdir -p "$RUN"
KEY="$(cat "${KEY_FILE:-$HOME/.cloudshift-demo-key}")"
post() { curl -sS -X POST -H 'content-type: application/json' -H "x-demo-key: $KEY" -d "$2" "$URL$1"; echo; }

echo "== reset and seed $SEED orders into Blue"
post /demo/reset '{"wipe": true}'
post /demo/seed "{\"count\": $SEED, \"customers\": 20}"

echo "== traffic: $RATE ops/s for $SECONDS_OF_LOAD s"
python3 scripts/loadgen.py --url "$URL" --seconds "$SECONDS_OF_LOAD" --rate "$RATE" \
        --out "$RUN/loadgen.json" > "$RUN/loadgen-summary.json" &
LOAD_PID=$!
sleep 30

echo "== migrate ($TRANSFORM)"
post /migrations "{\"transform\": \"$TRANSFORM\"}" | tee "$RUN/start.json"
while true; do
  curl -sS "$URL/status" > "$RUN/status.json"
  PHASE=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["control"]["phase"])' "$RUN/status.json")
  echo "   $(date +%T) phase=$PHASE"
  [[ "$PHASE" == "COMPLETED" || "$PHASE" == "ABORTED" ]] && break
  sleep 3
done

echo "== waiting for the traffic run to finish and verify every order"
wait $LOAD_PID
cat "$RUN/loadgen-summary.json"

BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK" \
         --query "Stacks[0].Outputs[?OutputKey=='ReportsBucketName'].OutputValue" --output text)
MID=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["migrationId"])' "$RUN/start.json")
aws s3 cp "s3://$BUCKET/reports/$MID.json" "$RUN/report.json" 2>/dev/null || echo "(no report: migration was refused)"
EXEC_ARN=$(aws stepfunctions list-executions --state-machine-arn "$(aws cloudformation describe-stacks \
           --stack-name "$STACK" --query "Stacks[0].Outputs[?OutputKey=='StateMachineArn'].OutputValue" --output text)" \
           --query "executions[?name=='$MID'].executionArn" --output text)
aws stepfunctions get-execution-history --execution-arn "$EXEC_ARN" --max-items 200 > "$RUN/execution-history.json"
python3 scripts/summarize.py "$RUN" | tee "$RUN/SUMMARY.md"
