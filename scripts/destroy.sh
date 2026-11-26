#!/usr/bin/env bash
# Removes everything. The reports bucket must be empty before CloudFormation can delete it.
# The tables have deletion protection (REL09-BP01), so it is switched off first; PITR history
# is deleted together with the tables.
set -euo pipefail
STACK="${STACK:-cloudshift}"
BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK" \
         --query "Stacks[0].Outputs[?OutputKey=='ReportsBucketName'].OutputValue" --output text 2>/dev/null || true)
[[ -n "${BUCKET:-}" && "$BUCKET" != "None" ]] && aws s3 rm "s3://$BUCKET" --recursive
TABLES=$(aws cloudformation describe-stack-resources --stack-name "$STACK" \
         --query "StackResources[?ResourceType=='AWS::DynamoDB::Table'].PhysicalResourceId" --output text 2>/dev/null || true)
for T in $TABLES; do
  echo "disabling deletion protection on $T"
  aws dynamodb update-table --table-name "$T" --no-deletion-protection-enabled \
    --query 'TableDescription.TableName' --output text
  aws dynamodb wait table-exists --table-name "$T"
done
sam delete --stack-name "$STACK" --no-prompts
echo "Check: aws cloudformation describe-stacks --stack-name $STACK  (should say it does not exist)"
