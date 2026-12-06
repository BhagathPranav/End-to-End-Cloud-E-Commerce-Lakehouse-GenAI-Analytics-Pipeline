terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# -----------------------------------------------------------------------------
# 1. Data Lake Storage (S3 Bucket with Encryption & Lifecycle)
# -----------------------------------------------------------------------------
resource "aws_s3_bucket" "lakehouse" {
  bucket = var.s3_bucket_name
}

resource "aws_s3_bucket_versioning" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  rule {
    id     = "bronze-ia-transition"
    status = "Enabled"
    filter {
      prefix = "bronze/"
    }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
  }
}

# -----------------------------------------------------------------------------
# 2. IAM Role & Policy for Lambda Ingestion
# -----------------------------------------------------------------------------
resource "aws_iam_role" "lambda_ingestion" {
  name = "${var.project_name}-lambda-ingestion-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "lambda_s3_logs" {
  name = "${var.project_name}-lambda-s3-logs"
  role = aws_iam_role.lambda_ingestion.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:GetObject", "s3:ListBucket"]
        Resource = [aws_s3_bucket.lakehouse.arn, "${aws_s3_bucket.lakehouse.arn}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      }
    ]
  })
}

# -----------------------------------------------------------------------------
# 3. Lambda Function + EventBridge Daily Schedule
# -----------------------------------------------------------------------------
resource "aws_lambda_function" "ingestion" {
  function_name = "${var.project_name}-bronze-ingestion"
  role          = aws_iam_role.lambda_ingestion.arn
  handler       = "src.ingestion.lambda_handler.handler"
  runtime       = "python3.11"
  timeout       = 60
  memory_size   = 256
  filename      = var.lambda_zip_path

  environment {
    variables = {
      STORAGE_BACKEND = "aws"
      S3_BUCKET       = aws_s3_bucket.lakehouse.bucket
    }
  }
}

resource "aws_cloudwatch_event_rule" "daily_ingestion" {
  name                = "${var.project_name}-daily-ingestion"
  description         = "Trigger daily e-commerce CSV + FX JSON ingestion"
  schedule_expression = var.ingestion_schedule
}

resource "aws_cloudwatch_event_target" "lambda_target" {
  rule      = aws_cloudwatch_event_rule.daily_ingestion.name
  target_id = "BronzeIngestionLambda"
  arn       = aws_lambda_function.ingestion.arn
}

resource "aws_lambda_permission" "allow_eventbridge" {
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.ingestion.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.daily_ingestion.arn
}

# -----------------------------------------------------------------------------
# 4. AWS Glue Data Catalog & Amazon Athena Workgroup
# -----------------------------------------------------------------------------
resource "aws_glue_catalog_database" "lakehouse" {
  name = replace(var.project_name, "-", "_")
}

resource "aws_athena_workgroup" "lakehouse" {
  name = "${var.project_name}-workgroup"
  configuration {
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lakehouse.bucket}/athena-results/"
    }
  }
}
