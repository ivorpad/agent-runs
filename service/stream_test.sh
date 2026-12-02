# 1. Endpoint: your ALB (or custom domain) plus stage, the private API id, and an owner id from your auth
export API_HOST="<alb-or-domain>/prod"
export API_ID="<rest-api-id>"          # sent as x-apigw-api-id when no custom domain is mapped
export OWNER="<owner-id>"              # stand-in for your auth layer

# 2. Start a run on a chat; the reply carries the run id
export RUN_ID=$(curl -s -X POST "http://$API_HOST/api/chats/chat-1/runs" \
  -H "x-apigw-api-id: $API_ID" -H "x-owner: $OWNER" -H 'Content-Type: application/json' \
  -d '{"q":"Use slow_lookup for order A1 with seconds=90, then tell me when it shipped."}' \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["run_id"])')
echo "run: $RUN_ID"

# 3. Stream it: each line with its arrival time, then a [curl] summary
curl -sN --max-time 900 -H "x-apigw-api-id: $API_ID" -H "x-owner: $OWNER" \
  -w '\n[curl] exit=%{exitcode} http=%{http_code} ttfb=%{time_starttransfer}s total=%{time_total}s\n' \
  "http://$API_HOST/api/runs/$RUN_ID/stream?after=0" \
| perl -MTime::HiRes=time -ne 'BEGIN{$|=1;$t=time} chomp; next if $_ eq "" or /^id:/; printf "%7.2fs  %.100s\n", time-$t, $_'

# Expect: tool_called, pings every ~15 s through the 90 s tool call, continued (budget), text, done, exit=0.
# Stops near 60 s with exit 18/56: the ALB idle timeout cut it. All lines at once at the end: something buffers.
