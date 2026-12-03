"""Send N fake 30 s runs through each path at once, then report start delay, drops, duplicates."""
import json, sys, time, statistics, boto3
R = "eu-west-2"; N = int(sys.argv[1]) if len(sys.argv) > 1 else 20
out = {o["OutputKey"]: o["OutputValue"] for o in boto3.client("cloudformation", region_name=R)
       .describe_stacks(StackName="queue-vs-async")["Stacks"][0]["Outputs"]}
lam, sqs = boto3.client("lambda", region_name=R), boto3.client("sqs", region_name=R)
table = boto3.resource("dynamodb", region_name=R).Table(out["Table"])
t0 = time.time()
for i in range(N):
    now = time.time()
    lam.invoke(FunctionName=out["AsyncFn"], InvocationType="Event", Payload=json.dumps({"id": f"async-{i:02}", "sent": now}))
    sqs.send_message(QueueUrl=out["QueueUrl"], MessageBody=json.dumps({"id": f"sqs-{i:02}", "sent": now}))
print(f"sent {N} per mode in {time.time()-t0:.1f}s", flush=True)
deadline = t0 + 20 * 60
while True:
    items = table.scan()["Items"]
    done = {m: sum(1 for x in items if x["mode"] == m and "ended" in x) for m in ("async", "sqs")}
    print(f"t+{time.time()-t0:5.0f}s done {done}", flush=True)
    if all(v == N for v in done.values()) or time.time() > deadline:
        break
    time.sleep(30)
for m in ("async", "sqs"):
    xs = sorted((x for x in items if x["mode"] == m), key=lambda x: float(x["started"]))
    delays = [float(x["started"]) - float(x["sent"]) for x in xs]
    starts = [round(float(x["started"]) - t0) for x in xs]
    print(f"\n{m}: started {len(xs)}/{N}, finished {sum('ended' in x for x in xs)}, duplicates {sum(int(x['attempts'])>1 for x in xs)}")
    if delays:
        print(f"  start delay s: min {min(delays):.0f} median {statistics.median(delays):.0f} max {max(delays):.0f}")
        print(f"  start times (s after send): {starts}")
        ends = [float(x['ended']) - t0 for x in xs if 'ended' in x]
        if ends: print(f"  last finished at t+{max(ends):.0f}s (ideal with 2 workers: {30*((N+1)//2)}s)")
