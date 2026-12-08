resource "aws_lambda_function" "bronze_compactor" {
  function_name    = "materia-bronze-compactor"
  role             = aws_iam_role.lambda_ex.arn
  handler          = "handler.lambda_handler"
  runtime          = "python3.12"
  filename         = "${path.module}/../lambdas/bronze/bronze_lambda.zip"
  source_code_hash = filebase64sha256("${path.module}/../lambdas/bronze/bronze_lambda.zip")
  timeout          = 30
  memory_size      = 512

  environment {
    variables = {
      BRONZE_BUCKET = aws_s3_bucket.bronze.bucket
    }
  }
}

resource "aws_lambda_event_source_mapping" "kinesis_to_bronze" {
  event_source_arn                   = aws_kinesis_stream.materia_events.arn
  function_name                      = aws_lambda_function.bronze_compactor.arn
  starting_position                  = "TRIM_HORIZON"
  batch_size                         = 100
  maximum_batching_window_in_seconds = 5

  depends_on = [aws_iam_role_policy.lambda_bronze_policy]
}

resource "aws_lambda_function" "silver_transformer" {
  function_name    = "materia-silver-transformer"
  role             = aws_iam_role.lambda_ex.arn
  handler          = "handler.lambda_handler"
  runtime          = "python3.12"
  filename         = "${path.module}/../lambdas/silver/silver_lambda.zip"
  source_code_hash = filebase64sha256("${path.module}/../lambdas/silver/silver_lambda.zip")
  timeout          = 30
  memory_size      = 512

  environment {
    variables = {
      SILVER_BUCKET = aws_s3_bucket.silver.bucket
    }
  }
}

resource "aws_lambda_permission" "allow_s3_invoke_silver" {
  statement_id  = "AllowExecutionFromS3Bronze"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.silver_transformer.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = aws_s3_bucket.bronze.arn
}

resource "aws_s3_bucket_notification" "bronze_to_silver" {
  bucket = aws_s3_bucket.bronze.id

  lambda_function {
    lambda_function_arn = aws_lambda_function.silver_transformer.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "edits/"
    filter_suffix       = ".parquet"
  }

  depends_on = [aws_lambda_permission.allow_s3_invoke_silver]
}
