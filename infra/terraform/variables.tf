variable "aws_region" {
  description = "AWS region for the Lakehouse"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Prefix for AWS resources"
  type        = string
  default     = "ecommerce-lakehouse"
}

variable "s3_bucket_name" {
  description = "Globally unique S3 bucket name for Bronze/Silver/Gold/Audit layers"
  type        = string
}

variable "lambda_zip_path" {
  description = "Path to packaged Lambda deployment zip"
  type        = string
  default     = "../../dist/lambda_ingestion.zip"
}

variable "ingestion_schedule" {
  description = "EventBridge cron expression for daily ingestion"
  type        = string
  default     = "cron(0 2 * * ? *)"
}
