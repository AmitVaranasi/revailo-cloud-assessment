# Part 2 Cloud Proof — Step Functions + Lambda + DynamoDB Workflow

## 1. Environment Metadata

- **AWS Region:** `us-east-1`
- **UTC Timestamp (smoke run):** `2026-12-03T23:49:44Z` (apply completed `2026-12-03T23:49:13Z`, teardown verified `2026-12-03T23:51:55Z`)
- **Account ID:** Redacted as `<ACCOUNT_ID>` across all commands and outputs below.
- **Tooling:** Terraform `v1.16.4` (`hashicorp/aws v5.100.0`, `hashicorp/archive v2.8.1`), AWS CLI `2.38.5`, Lambda runtime `python3.12`.
- **IAM & Cost Hygiene:**
  - DynamoDB uses on-demand capacity (`PAY_PER_REQUEST`). No VPC, NAT gateway, EC2, RDS, or provisioned concurrency resources were created.
  - The Lambda log group (`/aws/lambda/revailo-takeoff-demo-page-worker`, 7-day retention) is managed explicitly in Terraform with `depends_on` before `aws_lambda_function.worker`; the Lambda role grants only `logs:CreateLogStream` and `logs:PutLogEvents` on that log group ARN (no `logs:CreateLogGroup`) and only `dynamodb:PutItem` on the results table ARN.
  - Step Functions CloudWatch log delivery was intentionally omitted (Standard execution history and output provide full verification) so the Step Functions IAM role remains strictly least-privilege with zero `Resource: "*"` statements, plus `aws:SourceAccount` and `aws:SourceArn` confused-deputy conditions on its trust policy.

---

## 2. Terraform Validation, Apply, and Execution Reaching `SUCCEEDED`

### Format & Validate

```bash
cd cloud
terraform fmt -check -no-color
terraform validate -no-color
```

Observed output:

```text
# terraform fmt -check -no-color -> exit code 0 (no diff)
Success! The configuration is valid.
```

### Apply

```bash
terraform apply -auto-approve -no-color
```

Observed output (8 Terraform-managed resources created; account IDs redacted):

```text
aws_cloudwatch_log_group.worker: Creation complete after 1s [id=/aws/lambda/revailo-takeoff-demo-page-worker]
aws_iam_role.lambda_worker: Creation complete after 1s [id=revailo-takeoff-demo-lambda-role]
aws_iam_role.sfn: Creation complete after 1s [id=revailo-takeoff-demo-sfn-role]
aws_dynamodb_table.results: Creation complete after 15s [id=revailo-takeoff-demo-results]
aws_iam_role_policy.lambda_worker: Creation complete after 0s [id=revailo-takeoff-demo-lambda-role:revailo-takeoff-demo-lambda-policy]
aws_lambda_function.worker: Creation complete after 7s [id=revailo-takeoff-demo-page-worker]
aws_iam_role_policy.sfn: Creation complete after 0s [id=revailo-takeoff-demo-sfn-role:revailo-takeoff-demo-sfn-policy]
aws_sfn_state_machine.takeoff: Creation complete after 0s [id=arn:aws:states:us-east-1:<ACCOUNT_ID>:stateMachine:revailo-takeoff-demo-workflow]

Outputs:

aws_region = "us-east-1"
dynamodb_table_name = "revailo-takeoff-demo-results"
lambda_function_name = "revailo-takeoff-demo-page-worker"
lambda_log_group_name = "/aws/lambda/revailo-takeoff-demo-page-worker"
lambda_role_name = "revailo-takeoff-demo-lambda-role"
sfn_role_name = "revailo-takeoff-demo-sfn-role"
state_machine_arn = "arn:aws:states:us-east-1:<ACCOUNT_ID>:stateMachine:revailo-takeoff-demo-workflow"
```

---

## 3. Live Smoke Run, Idempotent Replay, and Consistent-Read DynamoDB Queries

Repeatable script: [`./smoke.sh`](./smoke.sh) (generates a fresh UTC `job_id`, runs Execution 1, queries DynamoDB by `job_id` with `--consistent-read`, replays Execution 2 with a new execution name and the same `job_id`, and re-queries DynamoDB).

```bash
./smoke.sh
```

Underlying AWS CLI commands executed by `./smoke.sh`:

```bash
# Run 1
aws stepfunctions start-execution \
  --region us-east-1 \
  --state-machine-arn arn:aws:states:us-east-1:<ACCOUNT_ID>:stateMachine:revailo-takeoff-demo-workflow \
  --name smoke-20261203T234944Z-run1 \
  --input '{"job_id":"smoke-20261203T234944Z","pages":[1,2,3]}'

aws stepfunctions describe-execution \
  --region us-east-1 \
  --execution-arn arn:aws:states:us-east-1:<ACCOUNT_ID>:execution:revailo-takeoff-demo-workflow:smoke-20261203T234944Z-run1 \
  --query '{status: status, startDate: startDate, stopDate: stopDate, output: output}'

aws dynamodb query \
  --region us-east-1 \
  --table-name revailo-takeoff-demo-results \
  --consistent-read \
  --key-condition-expression "job_id = :jid" \
  --expression-attribute-values '{":jid":{"S":"smoke-20261203T234944Z"}}' \
  --query '{Count: Count, Items: Items}'

# Run 2 (new execution name, same job_id)
aws stepfunctions start-execution \
  --region us-east-1 \
  --state-machine-arn arn:aws:states:us-east-1:<ACCOUNT_ID>:stateMachine:revailo-takeoff-demo-workflow \
  --name smoke-20261203T234944Z-run2 \
  --input '{"job_id":"smoke-20261203T234944Z","pages":[1,2,3]}'

# Same describe-execution (for -run2) and consistent-read dynamodb query
```

Observed output from `./smoke.sh` (account IDs redacted; note that AWS CLI formats `startDate`/`stopDate` in the host's local timezone `-08:00`, where `15:49:45-08:00` equals `23:49:45Z` UTC):

```text
UTC timestamp: 2026-12-03T23:49:44Z
Region:        us-east-1
Job ID:        smoke-20261203T234944Z

=== Starting execution: smoke-20261203T234944Z-run1 (job_id=smoke-20261203T234944Z) ===
executionArn: arn:aws:states:us-east-1:<ACCOUNT_ID>:execution:revailo-takeoff-demo-workflow:smoke-20261203T234944Z-run1
{
    "status": "SUCCEEDED",
    "startDate": "2026-12-03T15:49:45.949000-08:00",
    "stopDate": "2026-12-03T15:49:47.026000-08:00",
    "output": "[{\"job_id\":\"smoke-20261203T234944Z\",\"page_no\":1,\"area_sqft\":10,\"written\":true},{\"job_id\":\"smoke-20261203T234944Z\",\"page_no\":2,\"area_sqft\":20,\"written\":true},{\"job_id\":\"smoke-20261203T234944Z\",\"page_no\":3,\"area_sqft\":30,\"written\":true}]"
}
=== DynamoDB Query (after run 1, consistent-read, job_id=smoke-20261203T234944Z) ===
{
    "Count": 3,
    "Items": [
        {
            "job_id": {
                "S": "smoke-20261203T234944Z"
            },
            "area_sqft": {
                "N": "10"
            },
            "page_no": {
                "N": "1"
            }
        },
        {
            "job_id": {
                "S": "smoke-20261203T234944Z"
            },
            "area_sqft": {
                "N": "20"
            },
            "page_no": {
                "N": "2"
            }
        },
        {
            "area_sqft": {
                "N": "30"
            },
            "job_id": {
                "S": "smoke-20261203T234944Z"
            },
            "page_no": {
                "N": "3"
            }
        }
    ]
}

=== Starting execution: smoke-20261203T234944Z-run2 (job_id=smoke-20261203T234944Z) ===
executionArn: arn:aws:states:us-east-1:<ACCOUNT_ID>:execution:revailo-takeoff-demo-workflow:smoke-20261203T234944Z-run2
{
    "status": "SUCCEEDED",
    "startDate": "2026-12-03T15:49:49.940000-08:00",
    "stopDate": "2026-12-03T15:49:50.148000-08:00",
    "output": "[{\"job_id\":\"smoke-20261203T234944Z\",\"page_no\":1,\"area_sqft\":10,\"written\":false},{\"job_id\":\"smoke-20261203T234944Z\",\"page_no\":2,\"area_sqft\":20,\"written\":false},{\"job_id\":\"smoke-20261203T234944Z\",\"page_no\":3,\"area_sqft\":30,\"written\":false}]"
}
=== DynamoDB Query (after replay run 2 (same job_id), consistent-read, job_id=smoke-20261203T234944Z) ===
{
    "Count": 3,
    "Items": [
        {
            "job_id": {
                "S": "smoke-20261203T234944Z"
            },
            "area_sqft": {
                "N": "10"
            },
            "page_no": {
                "N": "1"
            }
        },
        {
            "job_id": {
                "S": "smoke-20261203T234944Z"
            },
            "area_sqft": {
                "N": "20"
            },
            "page_no": {
                "N": "2"
            }
        },
        {
            "area_sqft": {
                "N": "30"
            },
            "job_id": {
                "S": "smoke-20261203T234944Z"
            },
            "page_no": {
                "N": "3"
            }
        }
    ]
}
```

Key verification points:
- Run 1 returned `"written": true` for pages `1, 2, 3` and DynamoDB returned `Count: 3` with `area_sqft` values `10`, `20`, `30`.
- Replay Run 2 (new execution name `-run2`, same `job_id`) reached `SUCCEEDED` with `"written": false` for all 3 pages (proving `ConditionalCheckFailedException` was handled cleanly without mutating rows), and the consistent-read query returned `Count: 3` with the exact same 3 rows unchanged.

---

## 4. Teardown and Post-Destroy Verification

### Destroy

```bash
terraform destroy -auto-approve -no-color
```

Observed output (account IDs redacted):

```text
Plan: 0 to add, 0 to change, 8 to destroy.

aws_sfn_state_machine.takeoff: Destroying... [id=arn:aws:states:us-east-1:<ACCOUNT_ID>:stateMachine:revailo-takeoff-demo-workflow]
aws_sfn_state_machine.takeoff: Destruction complete after 1m5s
aws_iam_role_policy.sfn: Destroying... [id=revailo-takeoff-demo-sfn-role:revailo-takeoff-demo-sfn-policy]
aws_iam_role_policy.sfn: Destruction complete after 0s
aws_iam_role.sfn: Destroying... [id=revailo-takeoff-demo-sfn-role]
aws_lambda_function.worker: Destroying... [id=revailo-takeoff-demo-page-worker]
aws_iam_role.sfn: Destruction complete after 1s
aws_lambda_function.worker: Destruction complete after 1s
aws_iam_role_policy.lambda_worker: Destroying... [id=revailo-takeoff-demo-lambda-role:revailo-takeoff-demo-lambda-policy]
aws_iam_role_policy.lambda_worker: Destruction complete after 0s
aws_cloudwatch_log_group.worker: Destroying... [id=/aws/lambda/revailo-takeoff-demo-page-worker]
aws_iam_role.lambda_worker: Destroying... [id=revailo-takeoff-demo-lambda-role]
aws_dynamodb_table.results: Destroying... [id=revailo-takeoff-demo-results]
aws_iam_role.lambda_worker: Destruction complete after 1s
aws_cloudwatch_log_group.worker: Destruction complete after 1s
aws_dynamodb_table.results: Destruction complete after 8s

Destroy complete! Resources: 8 destroyed.
```

### Final Check That Every Terraform-Managed Resource Is Gone

```bash
./verify_destroy.sh \
  us-east-1 \
  arn:aws:states:us-east-1:<ACCOUNT_ID>:stateMachine:revailo-takeoff-demo-workflow \
  revailo-takeoff-demo-page-worker \
  revailo-takeoff-demo-results \
  /aws/lambda/revailo-takeoff-demo-page-worker \
  revailo-takeoff-demo-lambda-role \
  revailo-takeoff-demo-sfn-role
```

Observed output (confirming all 6 resource types — including both IAM roles and the Terraform-managed CloudWatch log group — are completely deleted):

```text
=== 1. Step Functions state machine ===

aws: [ERROR]: An error occurred (StateMachineDoesNotExist) when calling the DescribeStateMachine operation: State Machine Does Not Exist: 'arn:aws:states:us-east-1:<ACCOUNT_ID>:stateMachine:revailo-takeoff-demo-workflow'
=== 2. Lambda function ===

aws: [ERROR]: An error occurred (ResourceNotFoundException) when calling the GetFunction operation: Function not found: arn:aws:lambda:us-east-1:<ACCOUNT_ID>:function:revailo-takeoff-demo-page-worker

Additional error details:
Type: User
=== 3. DynamoDB table ===

aws: [ERROR]: An error occurred (ResourceNotFoundException) when calling the DescribeTable operation: Requested resource not found: Table: revailo-takeoff-demo-results not found
=== 4. CloudWatch log group ===
[]
=== 5. Lambda IAM role ===

aws: [ERROR]: An error occurred (NoSuchEntity) when calling the GetRole operation: The role with name revailo-takeoff-demo-lambda-role cannot be found.
=== 6. Step Functions IAM role ===

aws: [ERROR]: An error occurred (NoSuchEntity) when calling the GetRole operation: The role with name revailo-takeoff-demo-sfn-role cannot be found.
```

---

## 5. What Could Not Be Verified & Next Cloud Failure Mode to Test

### What could not be verified in this demo
- **Account-wide cross-job / cross-environment concurrency limiting:** As noted in `ASSIGNMENT.md`, Step Functions `Map` `MaxConcurrency = 5` bounds only a single execution and does not enforce the external vision service's account-wide 10-call ceiling across concurrent jobs or environments (`prod`/`staging`/`dev`). The production design (central SQS queue + reserved-concurrency-10 proxy Lambda with `.waitForTaskToken`, or DynamoDB lease-slot table) is detailed in [`../REPORT.md`](../REPORT.md).
- **Large-scale fan-out and Step Functions payload limits:** Only 3 pages (`[1, 2, 3]`) were tested; a 500-page `Map` execution returning per-page payloads could approach Step Functions' 256 KB state payload limit unless outputs are trimmed or written to S3 / run via Distributed Map.
- **Transient Lambda/DynamoDB throttling under burst load and real PDF/vision latency:** Both smoke runs succeeded on the first attempt with a deterministic stand-in measurement, so the `Map` task `Retry` policy (`Lambda.ServiceException`, `Lambda.TooManyRequestsException`, `Lambda.SdkClientException`) and boto3's default standard DynamoDB retry behavior were not triggered live.
- **Per-page error isolation (`Catch` inside `Map`) and strict worker input validation:** For this minimal demo, the `Map` state omits a `Catch` branch (so a permanent per-page failure would fail the whole execution rather than recording a failed page and continuing, unlike the production architecture noted in `REPORT.md`), and `worker.py` assumes valid positive `page_no` inputs from the orchestrator.
- **Atomic multi-table job-counter accounting:** This demo writes only page rows to `results` and does not maintain a separate `jobs` summary item (`pages_done` / `pages_failed`) via `TransactWriteItems`.

### One cloud failure mode to test next
**Mid-flight Lambda timeout or post-write failure triggering a Step Functions `Map` retry (the cloud equivalent of Part 1 Defect 1):**
Inject a fault where the Lambda worker sleeps past its `timeout` (10s) or raises a transient exception **after** `_TABLE.put_item(...)` has succeeded on page 2, forcing Step Functions' `Map` `Retry` block to re-invoke the Lambda for `(job_id, 2)` (and verify on a separate test that an unrecoverable page error is caught cleanly by a `Catch` branch in the `Map` state rather than aborting the entire execution). Confirm that:
1. The retried invocation hits `ConditionalCheckFailedException`, returns `written: false`, and succeeds cleanly.
2. Consistent-read `dynamodb query` still returns `Count: 3` with areas `10`, `20`, `30` (zero duplicate rows or altered values).
3. In a full production stack with a `jobs` counter item, a `TransactWriteItems` combining the conditional `Put` into `results` and `ADD pages_done :one` prevents double-incrementing `pages_done` on that retry.
