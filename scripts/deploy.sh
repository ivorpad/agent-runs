#!/bin/bash
# Deploy (or update) the test stack end to end. Safe to rerun.
#
#   OPENAI_KEY_CMD='vault get OPENAI_API_KEY' scripts/deploy.sh [stack-name]
#
# OPENAI_KEY_CMD prints the OpenAI key; it is read only when the secret does not exist yet, and
# whitespace is stripped (a trailing newline in the key makes every OpenAI call fail with
# "Connection error"). Extra CloudFormation parameters go in PARAMS, e.g. PARAMS="TestHooks=1".
#
# Besides the stack, this creates two things the stack does not own: the secret
# <stack>/openai and the code bucket <stack>-code-<account>. scripts/destroy.sh removes all three.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"
STACK="${1:-agent-runs-test}"
R="${AWS_REGION:-eu-west-2}"
ACCT=$(aws sts get-caller-identity --query Account --output text)
BKT="$STACK-code-$ACCT"
SECRET="$STACK/openai"
IP=$(curl -s https://checkip.amazonaws.com | tr -d '[:space:]')

scripts/build_lambda.sh >/dev/null
aws s3api head-bucket --bucket "$BKT" 2>/dev/null ||
  aws s3api create-bucket --bucket "$BKT" --region "$R" --create-bucket-configuration "LocationConstraint=$R" >/dev/null
aws s3 cp --quiet build/fn.zip "s3://$BKT/fn.zip"
echo "code: s3://$BKT/fn.zip"

if ! ARN=$(aws secretsmanager describe-secret --region "$R" --secret-id "$SECRET" --query ARN --output text 2>/dev/null); then
  : "${OPENAI_KEY_CMD:?set OPENAI_KEY_CMD to a command that prints the OpenAI key}"
  key_file=$(mktemp)
  trap 'rm -f "$key_file"' EXIT
  bash -c "$OPENAI_KEY_CMD" | tr -d '[:space:]' > "$key_file"
  ARN=$(aws secretsmanager create-secret --region "$R" --name "$SECRET" --tags "Key=purpose,Value=$STACK" \
    --secret-string "file://$key_file" --query ARN --output text)
fi
echo "secret: $SECRET"

# shellcheck disable=SC2086
aws cloudformation deploy --region "$R" --stack-name "$STACK" --template-file service/template.yaml \
  --capabilities CAPABILITY_IAM --tags "purpose=$STACK" --no-fail-on-empty-changeset \
  --parameter-overrides CodeBucket="$BKT" CodeKey=fn.zip OpenAISecretArn="$ARN" OpenAISecretName="$SECRET" \
  ClientCidr="$IP/32" ${PARAMS:-}
aws cloudformation describe-stacks --region "$R" --stack-name "$STACK" --query 'Stacks[0].Outputs' \
  --output json > service/outputs.json
out() { python3 -c "import json,sys;print({o['OutputKey']:o['OutputValue'] for o in json.load(open('service/outputs.json'))}[sys.argv[1]])" "$1"; }

# Code changes alone don't touch the template, so push the zip to both functions.
for fn in "$(out FunctionName)" "$(out WorkerFunctionName)"; do
  aws lambda update-function-code --region "$R" --function-name "$fn" --s3-bucket "$BKT" --s3-key fn.zip \
    --query LastUpdateStatus --output text >/dev/null
  aws lambda wait function-updated --region "$R" --function-name "$fn"
done

# The ALB reaches the private API through the execute-api VPC endpoint's IPs, which CloudFormation
# does not expose, so register them here (README Step 3, item 5). Registering twice is a no-op.
TG=$(out TargetGroupArn)
read -r -a ENIS <<< "$(aws ec2 describe-vpc-endpoints --region "$R" --vpc-endpoint-ids "$(out VpceId)" \
  --query 'VpcEndpoints[0].NetworkInterfaceIds' --output text)"
read -r -a IPS <<< "$(aws ec2 describe-network-interfaces --region "$R" --network-interface-ids "${ENIS[@]}" \
  --query 'NetworkInterfaces[].PrivateIpAddress' --output text)"
targets=()
for ip in "${IPS[@]}"; do targets+=("Id=$ip,Port=443"); done
aws elbv2 register-targets --region "$R" --target-group-arn "$TG" --targets "${targets[@]}"
for _ in $(seq 1 36); do
  states=$(aws elbv2 describe-target-health --region "$R" --target-group-arn "$TG" \
    --query 'TargetHealthDescriptions[].TargetHealth.State' --output text)
  [[ "$states" =~ initial ]] || break
  sleep 5
done
echo "targets: ${IPS[*]} -> $states"
[[ "$states" =~ unhealthy ]] && { echo "ALB targets unhealthy" >&2; exit 1; }
echo "ALB: http://$(out AlbDns)/prod   (send x-apigw-api-id: $(out ApiId))"
