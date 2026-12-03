provider "aws" {
  region = var.aws_region
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}
data "aws_region" "current" {}

locals {
  table_name         = "${var.name_prefix}-results"
  lambda_name        = "${var.name_prefix}-page-worker"
  state_machine_name = "${var.name_prefix}-workflow"
  lambda_role_name   = "${var.name_prefix}-lambda-role"
  sfn_role_name      = "${var.name_prefix}-sfn-role"
  state_machine_arn  = "arn:${data.aws_partition.current.partition}:states:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:stateMachine:${local.state_machine_name}"

  common_tags = {
    Project   = "revailo-assessment-part2"
    ManagedBy = "terraform"
  }
}

# ---------------------------------------------------------------------------
# DynamoDB table (on-demand, composite PK: job_id + page_no)
# ---------------------------------------------------------------------------

resource "aws_dynamodb_table" "results" {
  name         = local.table_name
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "job_id"
  range_key    = "page_no"

  attribute {
    name = "job_id"
    type = "S"
  }

  attribute {
    name = "page_no"
    type = "N"
  }

  tags = local.common_tags
}

# ---------------------------------------------------------------------------
# Lambda log group (created before function so Terraform owns and destroys it)
# ---------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "worker" {
  name              = "/aws/lambda/${local.lambda_name}"
  retention_in_days = var.log_retention_days
  tags              = local.common_tags
}

# ---------------------------------------------------------------------------
# Lambda execution role (least-privilege: PutItem on table, stream/events on log group)
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda_worker" {
  name               = local.lambda_role_name
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
  tags               = local.common_tags
}

data "aws_iam_policy_document" "lambda_permissions" {
  statement {
    sid       = "DynamoDBPutPageResult"
    effect    = "Allow"
    actions   = ["dynamodb:PutItem"]
    resources = [aws_dynamodb_table.results.arn]
  }

  statement {
    sid    = "CloudWatchLogsWrite"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["${aws_cloudwatch_log_group.worker.arn}:*"]
  }
}

resource "aws_iam_role_policy" "lambda_worker" {
  name   = "${var.name_prefix}-lambda-policy"
  role   = aws_iam_role.lambda_worker.id
  policy = data.aws_iam_policy_document.lambda_permissions.json
}

# ---------------------------------------------------------------------------
# Lambda worker function
# ---------------------------------------------------------------------------

data "archive_file" "worker_zip" {
  type        = "zip"
  source_file = "${path.module}/lambda/worker.py"
  output_path = "${path.module}/build/worker.zip"
}

resource "aws_lambda_function" "worker" {
  function_name    = local.lambda_name
  role             = aws_iam_role.lambda_worker.arn
  runtime          = "python3.12"
  handler          = "worker.handler"
  filename         = data.archive_file.worker_zip.output_path
  source_code_hash = data.archive_file.worker_zip.output_base64sha256
  timeout          = 10
  memory_size      = 128

  environment {
    variables = {
      RESULTS_TABLE = aws_dynamodb_table.results.name
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.worker,
    aws_iam_role_policy.lambda_worker,
  ]

  tags = local.common_tags
}

# ---------------------------------------------------------------------------
# Step Functions execution role (least-privilege, zero wildcard resources)
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "sfn_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = [local.state_machine_arn]
    }
  }
}

resource "aws_iam_role" "sfn" {
  name               = local.sfn_role_name
  assume_role_policy = data.aws_iam_policy_document.sfn_assume.json
  tags               = local.common_tags
}

data "aws_iam_policy_document" "sfn_permissions" {
  statement {
    sid     = "InvokePageWorker"
    effect  = "Allow"
    actions = ["lambda:InvokeFunction"]
    resources = [
      aws_lambda_function.worker.arn,
      "${aws_lambda_function.worker.arn}:*",
    ]
  }
}

resource "aws_iam_role_policy" "sfn" {
  name   = "${var.name_prefix}-sfn-policy"
  role   = aws_iam_role.sfn.id
  policy = data.aws_iam_policy_document.sfn_permissions.json
}

# ---------------------------------------------------------------------------
# Step Functions Standard state machine (Map -> Lambda worker)
# ---------------------------------------------------------------------------

resource "aws_sfn_state_machine" "takeoff" {
  name     = local.state_machine_name
  role_arn = aws_iam_role.sfn.arn
  type     = "STANDARD"

  definition = jsonencode({
    Comment = "Part 2 demo workflow: Map over pages and write idempotent page results to DynamoDB"
    StartAt = "MeasurePages"
    States = {
      MeasurePages = {
        Type           = "Map"
        ItemsPath      = "$.pages"
        MaxConcurrency = var.map_max_concurrency
        ItemSelector = {
          "job_id.$"  = "$.job_id"
          "page_no.$" = "$$.Map.Item.Value"
        }
        ItemProcessor = {
          ProcessorConfig = {
            Mode = "INLINE"
          }
          StartAt = "MeasurePage"
          States = {
            MeasurePage = {
              Type     = "Task"
              Resource = "arn:aws:states:::lambda:invoke"
              Parameters = {
                FunctionName = aws_lambda_function.worker.arn
                "Payload.$"  = "$"
              }
              OutputPath = "$.Payload"
              Retry = [
                {
                  ErrorEquals = [
                    "Lambda.ServiceException",
                    "Lambda.AWSLambdaException",
                    "Lambda.SdkClientException",
                    "Lambda.TooManyRequestsException",
                  ]
                  IntervalSeconds = 1
                  MaxAttempts     = 3
                  BackoffRate     = 2
                }
              ]
              End = true
            }
          }
        }
        End = true
      }
    }
  })

  depends_on = [aws_iam_role_policy.sfn]

  tags = local.common_tags
}
