variable "aws_region" {
  description = "AWS region for the Part 2 demo stack."
  type        = string
  default     = "us-east-1"
}

variable "name_prefix" {
  description = "Prefix applied to all Terraform-managed resources."
  type        = string
  default     = "revailo-takeoff-demo"
}

variable "log_retention_days" {
  description = "CloudWatch log retention in days for the Lambda worker log group."
  type        = number
  default     = 7
}

variable "map_max_concurrency" {
  description = "Modest per-execution Map concurrency for the demo workflow (not an account-wide limiter)."
  type        = number
  default     = 5
}
