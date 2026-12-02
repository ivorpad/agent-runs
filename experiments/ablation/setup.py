import json, os, time, boto3
R = "eu-west-2"; TAG = [{"Key": "purpose", "Value": "once-ablation"}]
ddb, sm, iam = boto3.client("dynamodb", region_name=R), boto3.client("secretsmanager", region_name=R), boto3.client("iam")
ddb.create_table(TableName="once-ablation", BillingMode="PAY_PER_REQUEST", Tags=TAG,
    KeySchema=[{"AttributeName": "PK", "KeyType": "HASH"}, {"AttributeName": "SK", "KeyType": "RANGE"}],
    AttributeDefinitions=[{"AttributeName": "PK", "AttributeType": "S"}, {"AttributeName": "SK", "AttributeType": "S"}])
ddb.get_waiter("table_exists").wait(TableName="once-ablation")
if not os.environ.get("OPENAI_API_KEY"):
    raise SystemExit("export OPENAI_API_KEY first")
sec = sm.create_secret(Name="once-ablation/openai", SecretString=os.environ["OPENAI_API_KEY"], Tags=TAG)["ARN"]
acct = boto3.client("sts").get_caller_identity()["Account"]
role = iam.create_role(RoleName="once-ablation-role", Tags=TAG, AssumeRolePolicyDocument=json.dumps({
    "Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}))["Role"]["Arn"]
iam.attach_role_policy(RoleName="once-ablation-role", PolicyArn="arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole")
iam.put_role_policy(RoleName="once-ablation-role", PolicyName="access", PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": [
    {"Effect": "Allow", "Action": ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"],
     "Resource": f"arn:aws:dynamodb:{R}:{acct}:table/once-ablation"},
    {"Effect": "Allow", "Action": "secretsmanager:GetSecretValue", "Resource": sec}]}))
open("experiments/ablation/role.arn", "w").write(role)
print("table, secret, role created")
