resource "aws_s3_bucket" "bronze" {
  bucket        = var.bronze_bucket_name
  force_destroy = true
}

resource "aws_s3_bucket" "silver" {
  bucket        = var.silver_bucket_name
  force_destroy = true
}
