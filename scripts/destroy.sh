#!/bin/bash
# Delete everything scripts/deploy.sh created: the stack, the secret holding the OpenAI key (no
# recovery window) and the code bucket. Then check that all three are gone.
#
#   scripts/destroy.sh [stack-name]
set -euo pipefail
STACK="${1:-agent-runs-test}"
R="${AWS_REGION:-eu-west-2}"
ACCT=$(aws sts get-caller-identity --query Account --output text)
BKT="$STACK-code-$ACCT"
SECRET="$STACK/openai"

aws cloudformation delete-stack --region "$R" --stack-name "$STACK"
aws cloudformation wait stack-delete-complete --region "$R" --stack-name "$STACK"
aws secretsmanager delete-secret --region "$R" --secret-id "$SECRET" --force-delete-without-recovery \
  >/dev/null 2>&1 || true
if aws s3api head-bucket --bucket "$BKT" >/dev/null 2>&1; then
  aws s3 rm --quiet "s3://$BKT" --recursive
  aws s3api delete-bucket --bucket "$BKT" --region "$R"
fi

# A forced secret delete finishes asynchronously: describe-secret can still find it for a few seconds.
for _ in $(seq 1 12); do
  aws secretsmanager describe-secret --region "$R" --secret-id "$SECRET" >/dev/null 2>&1 || break
  sleep 5
done

gone=0
aws cloudformation describe-stacks --region "$R" --stack-name "$STACK" >/dev/null 2>&1 && { echo "stack still exists"; gone=1; }
aws secretsmanager describe-secret --region "$R" --secret-id "$SECRET" >/dev/null 2>&1 && { echo "secret still exists"; gone=1; }
aws s3api head-bucket --bucket "$BKT" >/dev/null 2>&1 && { echo "bucket still exists"; gone=1; }
[ "$gone" = 0 ] && echo "deleted: stack $STACK, secret $SECRET, bucket $BKT"
exit "$gone"
