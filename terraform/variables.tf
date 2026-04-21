variable "project" {
  description = "Short project slug used to prefix resource names"
  type        = string
  default     = "event-stream-architect"
}

variable "aws_region" {
  type    = string
  default = "ap-southeast-2"
}

variable "vpc_id" {
  description = "VPC the MSK cluster lives in"
  type        = string
}

variable "private_subnet_ids" {
  description = "Three private subnets across AZs for MSK brokers"
  type        = list(string)
}

variable "topic_name" {
  type    = string
  default = "martech_events"
}

variable "snowflake_account" {
  type = string
}

variable "snowflake_username" {
  type = string
}

variable "snowflake_role" {
  type    = string
  default = "SYSADMIN"
}

variable "snowflake_database" {
  type    = string
  default = "MARTECH"
}

variable "snowflake_storage_role_arn" {
  description = "IAM role ARN that Snowflake's storage integration assumes"
  type        = string
}
