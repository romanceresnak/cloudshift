#!/usr/bin/env bash
# Deploy from your laptop or AWS CloudShell. No pipeline: SAM builds and deploys one stack.
set -euo pipefail
cd "$(dirname "$0")/.."
STACK="${STACK:-cloudshift}"
KEY_FILE="${KEY_FILE:-$HOME/.cloudshift-demo-key}"
[[ -f "$KEY_FILE" ]] || python3 -c 'import secrets; print(secrets.token_urlsafe(18))' > "$KEY_FILE"
sam build
sam deploy --stack-name "$STACK" --resolve-s3 --capabilities CAPABILITY_IAM \
           --parameter-overrides "DemoKey=$(cat "$KEY_FILE")" \
           --no-confirm-changeset --no-fail-on-empty-changeset
URL=$(aws cloudformation describe-stacks --stack-name "$STACK" \
      --query "Stacks[0].Outputs[?OutputKey=='AppUrl'].OutputValue" --output text)
echo
echo "Dashboard and API: $URL"
echo "Demo key (for Migrate / Seed / Reset): $(cat "$KEY_FILE")   stored in $KEY_FILE"
