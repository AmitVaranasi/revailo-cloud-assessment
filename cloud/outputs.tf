output "state_machine_arn" {
  description = "ARN of the Step Functions Standard state machine."
  value       = aws_sfn_state_machine.takeoff.arn
}

output "dynamodb_table_name" {
  description = "Name of the DynamoDB results table."
  value       = aws_dynamodb_table.results.name
}

output "lambda_function_name" {
  description = "Name of the per-page Lambda worker function."
  value       = aws_lambda_function.worker.function_name
}

output "lambda_log_group_name" {
  description = "Name of the Terraform-managed CloudWatch log group for the Lambda worker."
  value       = aws_cloudwatch_log_group.worker.name
}

output "lambda_role_name" {
  description = "Name of the Lambda execution IAM role."
  value       = aws_iam_role.lambda_worker.name
}

output "sfn_role_name" {
  description = "Name of the Step Functions execution IAM role."
  value       = aws_iam_role.sfn.name
}

output "aws_region" {
  description = "AWS region where the stack is deployed."
  value       = var.aws_region
}
