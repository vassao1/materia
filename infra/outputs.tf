output "bronze_bucket_name" {
  value = aws_s3_bucket.bronze.bucket
}

output "kinesis_stream_arn" {
  value = aws_kinesis_stream.materia_events.arn
}

output "lambda_role_arn" {
  value = aws_iam_role.lambda_ex.arn
}
