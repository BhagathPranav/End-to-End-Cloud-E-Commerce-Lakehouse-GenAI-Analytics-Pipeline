output "s3_bucket_name" {
  value = aws_s3_bucket.lakehouse.bucket
}

output "lambda_function_name" {
  value = aws_lambda_function.ingestion.function_name
}

output "glue_database_name" {
  value = aws_glue_catalog_database.lakehouse.name
}

output "athena_workgroup_name" {
  value = aws_athena_workgroup.lakehouse.name
}
