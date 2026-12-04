#!/usr/bin/env bash
# Repeatable smoke run for the Part 2 Step Functions -> Lambda -> DynamoDB stack.
# Runs execution 1 with a fresh job_id, asserts SUCCEEDED + written=true + 3 rows
# [10, 20, 30] via --consistent-read, then replays with a new execution name and
# the exact same job_id and asserts SUCCEEDED + written=false + exact same 3 rows.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

REGION="$(terraform output -raw aws_region)"
STATE_MACHINE_ARN="$(terraform output -raw state_machine_arn)"
TABLE_NAME="$(terraform output -raw dynamodb_table_name)"

JOB_ID="${1:-smoke-$(date -u +%Y%m%dT%H%M%SZ)}"
if [ "${#JOB_ID}" -gt 75 ]; then
  echo "ERROR: job_id length (${#JOB_ID}) exceeds 75 chars (Step Functions execution names max out at 80 chars with '-run1'/'-run2')." >&2
  exit 1
fi

INPUT_JSON="{\"job_id\":\"${JOB_ID}\",\"pages\":[1,2,3]}"
MAX_POLLS=60

run_and_wait() {
  local exec_name="$1"
  local expected_written="$2"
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
  local polls=0
  while [ "$status" = "RUNNING" ]; do
    polls=$((polls + 1))
    if [ "$polls" -gt "$MAX_POLLS" ]; then
      echo "ERROR: execution ${exec_name} still RUNNING after ${MAX_POLLS} checks" >&2
      exit 1
    fi
    sleep 1
    status="$(aws stepfunctions describe-execution \
      --region "$REGION" \
      --execution-arn "$exec_arn" \
      --query 'status' \
      --output text)"
  done

  local desc_json
  desc_json="$(aws stepfunctions describe-execution \
    --region "$REGION" \
    --execution-arn "$exec_arn" \
    --query '{status: status, startDate: startDate, stopDate: stopDate, output: output}' \
    --output json)"
  echo "$desc_json"

  if [ "$status" != "SUCCEEDED" ]; then
    echo "ERROR: execution ${exec_name} ended with status=${status}" >&2
    exit 1
  fi

  python3 - "$desc_json" "$expected_written" <<'PY'
import json, sys
desc = json.loads(sys.argv[1])
expected_written = sys.argv[2] == "true"
items = json.loads(desc["output"])
assert len(items) == 3, f"expected 3 map outputs, got {items}"
assert sorted(i["area_sqft"] for i in items) == [10, 20, 30], f"unexpected areas: {items}"
assert all(i["written"] is expected_written for i in items), (
    f"expected written={expected_written} on all items, got {items}"
)
PY
}

query_and_assert_table() {
  local label="$1"
  echo "=== DynamoDB Query (${label}, consistent-read, job_id=${JOB_ID}) ==="
  local query_json
  query_json="$(aws dynamodb query \
    --region "$REGION" \
    --table-name "$TABLE_NAME" \
    --consistent-read \
    --key-condition-expression "job_id = :jid" \
    --expression-attribute-values "{\":jid\":{\"S\":\"${JOB_ID}\"}}" \
    --query '{Count: Count, Items: Items}' \
    --output json)"
  echo "$query_json"

  python3 - "$query_json" "$JOB_ID" <<'PY'
import json, sys
data = json.loads(sys.argv[1])
job_id = sys.argv[2]
assert data["Count"] == 3, f"expected Count == 3, got {data['Count']}"
items = data["Items"]
assert len(items) == 3, f"expected 3 items, got {len(items)}"
pairs = sorted((int(i["page_no"]["N"]), int(i["area_sqft"]["N"])) for i in items)
assert pairs == [(1, 10), (2, 20), (3, 30)], f"unexpected rows: {pairs}"
assert all(i["job_id"]["S"] == job_id for i in items), f"unexpected job_id in {items}"
PY
}

echo "UTC timestamp: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "Region:        ${REGION}"
echo "Job ID:        ${JOB_ID}"
echo ""

run_and_wait "${JOB_ID}-run1" "true"
query_and_assert_table "after run 1"

echo ""
run_and_wait "${JOB_ID}-run2" "false"
query_and_assert_table "after replay run 2 (same job_id)"

echo ""
echo "PASS: both executions SUCCEEDED and DynamoDB holds exactly 3 rows [(1,10),(2,20),(3,30)]."
