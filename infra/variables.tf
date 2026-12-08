variable "aws_region" {
  description = "Região AWS usada no LocalStack"
  type        = string
  default     = "us-east-1"
}

variable "localstack_endpoint" {
  description = "URL do gateway do LocalStack"
  type        = string
  default     = "http://localhost:4566"
}

variable "bronze_bucket_name" {
  description = "Nome do bucket S3 da camada Bronze"
  type        = string
  default     = "materia-lakehouse-bronze"
}

variable "kinesis_stream_name" {
  description = "Nome do stream Kinesis de eventos da Wikipédia"
  type        = string
  default     = "materia-events-stream"
}

variable "silver_bucket_name" {
  description = "Nome do bucket S3 da camada Silver"
  type        = string
  default     = "materia-lakehouse-silver"
}
