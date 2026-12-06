#!/usr/bin/env bash
set -euo pipefail

BUCKET_NAME="${S3_BUCKET:-ecommerce-lakehouse}"
REGION="${AWS_REGION:-us-east-1}"

echo "[LocalStack Init] Creating S3 bucket: ${BUCKET_NAME}"
awslocal s3 mb "s3://${BUCKET_NAME}" --region "${REGION}" || true

echo "[LocalStack Init] Creating IAM role for Lambda ingestion"
awslocal iam create-role \
  --role-name lakehouse-ingestion-role \
  --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}' \
  >/dev/null 2>&1 || true

echo "[LocalStack Init] Registering EventBridge daily schedule rule"
awslocal events put-rule \
  --name daily-ecommerce-ingestion \
  --schedule-expression "cron(0 2 * * ? *)" \
  --state ENABLED \
  >/dev/null 2>&1 || true

echo "[LocalStack Init] S3, IAM, and EventBridge initialization complete."
