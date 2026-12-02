#!/bin/bash
# Build the Lambda zip: arm64 / Python 3.13 wheels + the agent_runs package + the Web Adapter entry.
# Usage: scripts/build_lambda.sh [out.zip]   (default build/fn.zip)
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
out="${1:-$root/build/fn.zip}"
stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT

uv pip install -q --target "$stage" --python-platform aarch64-manylinux2014 --python-version 3.13 \
  --only-binary :all: "openai-agents==0.26.2" fastapi uvicorn
rm -rf "$stage"/boto3 "$stage"/botocore "$stage"/s3transfer          # the Lambda runtime provides these
cp -R "$root/src/agent_runs" "$stage/agent_runs"
printf '#!/bin/bash\nexec python3 -m uvicorn agent_runs.main:app --host 127.0.0.1 --port 8080\n' > "$stage/run.sh"
chmod +x "$stage/run.sh"

mkdir -p "$(dirname "$out")"
rm -f "$out"
(cd "$stage" && zip -qr "$out" . -x '*/__pycache__/*')
ls -la "$out"
