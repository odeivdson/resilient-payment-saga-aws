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

variable "db_username" {
  description = "Master username for RDS PostgreSQL."
  type        = string
  default     = "saga_admin"
}

variable "db_password" {
  description = "Master password for RDS PostgreSQL (inject via TF_VAR_db_password or Secrets Manager)."
  type        = string
  sensitive   = true
}
