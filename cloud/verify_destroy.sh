#!/usr/bin/env bash
# Post-destroy verification script: checks that every Terraform-managed resource
# (state machine, Lambda function, DynamoDB table, CloudWatch log group, and both
# IAM roles) is completely gone.

set -u

REGION="${1:?Usage: $0 <region> <state_machine_arn> <lambda_name> <table_name> <log_group> <lambda_role> <sfn_role>}"
STATE_MACHINE_ARN="${2:?missing state_machine_arn}"
LAMBDA_NAME="${3:?missing lambda_name}"
TABLE_NAME="${4:?missing table_name}"
LOG_GROUP="${5:?missing log_group}"
LAMBDA_ROLE="${6:?missing lambda_role}"
SFN_ROLE="${7:?missing sfn_role}"

echo "=== 1. Step Functions state machine ==="
aws stepfunctions describe-state-machine --region "$REGION" --state-machine-arn "$STATE_MACHINE_ARN" 2>&1 || true

echo "=== 2. Lambda function ==="
aws lambda get-function --region "$REGION" --function-name "$LAMBDA_NAME" 2>&1 || true

echo "=== 3. DynamoDB table ==="
aws dynamodb describe-table --region "$REGION" --table-name "$TABLE_NAME" 2>&1 || true

echo "=== 4. CloudWatch log group ==="
aws logs describe-log-groups --region "$REGION" --log-group-name-prefix "$LOG_GROUP" --query 'logGroups[].logGroupName' --output json 2>&1 || true

echo "=== 5. Lambda IAM role ==="
aws iam get-role --role-name "$LAMBDA_ROLE" 2>&1 || true

echo "=== 6. Step Functions IAM role ==="
aws iam get-role --role-name "$SFN_ROLE" 2>&1 || true
