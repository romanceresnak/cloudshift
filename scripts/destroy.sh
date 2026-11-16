#!/usr/bin/env bash
# Removes everything. The reports bucket must be empty before CloudFormation can delete it.
set -euo pipefail
STACK="${STACK:-cloudshift}"
BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK" \
         --query "Stacks[0].Outputs[?OutputKey=='ReportsBucketName'].OutputValue" --output text 2>/dev/null || true)
[[ -n "${BUCKET:-}" && "$BUCKET" != "None" ]] && aws s3 rm "s3://$BUCKET" --recursive
sam delete --stack-name "$STACK" --no-prompts
echo "Check: aws cloudformation describe-stacks --stack-name $STACK  (should say it does not exist)"
