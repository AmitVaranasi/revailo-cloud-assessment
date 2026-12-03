#!/usr/bin/env bash
# Repeatable smoke run for the Part 2 Step Functions -> Lambda -> DynamoDB stack.
# Runs execution 1 with a fresh job_id, queries DynamoDB with --consistent-read,
# then replays with a new execution name and the exact same job_id and re-queries.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

REGION="$(terraform output -raw aws_region)"
STATE_MACHINE_ARN="$(terraform output -raw state_machine_arn)"
TABLE_NAME="$(terraform output -raw dynamodb_table_name)"

JOB_ID="${1:-smoke-$(date -u +%Y%m%dT%H%M%SZ)}"
INPUT_JSON="{\"job_id\":\"${JOB_ID}\",\"pages\":[1,2,3]}"

run_and_wait() {
  local exec_name="$1"
  echo "=== Starting execution: ${exec_name} (job_id=${JOB_ID}) ==="
  local exec_arn
  exec_arn="$(aws stepfunctions start-execution \
    --region "$REGION" \
    --state-machine-arn "$STATE_MACHINE_ARN" \
    --name "$exec_name" \
    --input "$INPUT_JSON" \
    --query 'executionArn' \
    --output text)"
  echo "executionArn: ${exec_arn}"

  local status="RUNNING"
  while [ "$status" = "RUNNING" ]; do
    sleep 1
    status="$(aws stepfunctions describe-execution \
      --region "$REGION" \
      --execution-arn "$exec_arn" \
      --query 'status' \
      --output text)"
  done

  aws stepfunctions describe-execution \
    --region "$REGION" \
    --execution-arn "$exec_arn" \
    --query '{status: status, startDate: startDate, stopDate: stopDate, output: output}' \
    --output json

  if [ "$status" != "SUCCEEDED" ]; then
    echo "ERROR: execution ${exec_name} ended with status=${status}" >&2
    exit 1
  fi
}

query_table() {
  local label="$1"
  echo "=== DynamoDB Query (${label}, consistent-read, job_id=${JOB_ID}) ==="
  aws dynamodb query \
    --region "$REGION" \
    --table-name "$TABLE_NAME" \
    --consistent-read \
    --key-condition-expression "job_id = :jid" \
    --expression-attribute-values "{\":jid\":{\"S\":\"${JOB_ID}\"}}" \
    --query '{Count: Count, Items: Items}' \
    --output json
}

echo "UTC timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "Region:        ${REGION}"
echo "Job ID:        ${JOB_ID}"
echo ""

run_and_wait "${JOB_ID}-run1"
query_table "after run 1"

echo ""
run_and_wait "${JOB_ID}-run2"
query_table "after replay run 2 (same job_id)"
