resource "aws_kinesis_stream" "materia_events" {
  name             = var.kinesis_stream_name
  shard_count      = 1
  retention_period = 24
}