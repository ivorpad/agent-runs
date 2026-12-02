import json, boto3
from botocore.config import Config
R = "eu-west-2"
lam = boto3.client("lambda", region_name=R, config=Config(read_timeout=200, retries={"max_attempts": 0}))
table = boto3.resource("dynamodb", region_name=R).Table("once-ablation")

def inv(ev):
    r = lam.invoke(FunctionName="once-ablation", Payload=json.dumps(ev).encode())
    body = r["Payload"].read().decode()
    return ("CRASHED: " + json.loads(body).get("errorType", body)[:60]) if r.get("FunctionError") else json.loads(body)

rows = []
for mode in ["none", "once"]:
    for rep in range(1, 4):
        rid = f"{mode}-b{rep}"; base = {"mode": mode, "run_id": rid, "chat_id": f"chat-{rid}"}
        a = inv({**base, "action": "start"})
        b = inv({**base, "action": "resume", "crash_after_tool": True})
        c = inv({**base, "action": "resume"})
        calls = int(table.get_item(Key={"PK": f"provider#{rid}", "SK": "A1"}, ConsistentRead=True).get("Item", {}).get("calls", 0))
        rows.append((mode, rep, a.get("status") if isinstance(a, dict) else a, b if isinstance(b, str) else b.get("status"),
                     c.get("output") if isinstance(c, dict) else c, calls))
        print(rows[-1], flush=True)
print("\nmode  rep  provider refunds")
for m, rep, *_, n in rows: print(f"{m:5} {rep:3}  {n}")
