variable "project_name" {
  description = "Project prefix for AWS resource naming."
  type        = string
  default     = "resilient-payment-saga"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)."
  type        = string
  default     = "dev"
}

variable "aws_region" {
  description = "AWS region for deployment."
  type        = string
  default     = "us-east-1"
}

variable "dlq_max_receive_count" {
  description = "Number of failed SQS receive attempts before routing to DLQ."
  type        = number
  default     = 3
}

variable "enable_multi_az" {
  description = "FinOps toggle: enable Multi-AZ for RDS PostgreSQL (recommended true for prod, false for dev)."
  type        = bool
  default     = false
}

variable "deletion_protection" {
  description = "Explicit RDS deletion protection toggle (defaults to true for prod, false otherwise)."
  type        = bool
  default     = null
}

variable "skip_final_snapshot" {
  description = "Explicit RDS skip_final_snapshot toggle (defaults to false for prod, true otherwise)."
  type        = bool
  default     = null
}

variable "db_username" {
  description = "Master username for RDS PostgreSQL (password managed automatically via Secrets Manager)."
  type        = string
  default     = "saga_admin"
}

variable "db_subnet_group_name" {
  description = "Optional private DB subnet group name for RDS PostgreSQL."
  type        = string
  default     = null
}

variable "vpc_security_group_ids" {
  description = "Optional list of least-privilege VPC security group IDs for RDS PostgreSQL."
  type        = list(string)
  default     = null
}
