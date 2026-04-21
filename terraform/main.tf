# Production-grade reference deployment for event-stream-architect.
#
# Wires together three modules:
#   - msk            AWS MSK (managed Kafka) cluster + topic config
#   - s3_lake        S3 bucket + prefixes for raw/curated Parquet tiers
#   - snowflake_sink Snowpipe + external stage pointing at the lake
#
# This is the "what it looks like in prod" artefact. For local iteration,
# use `docker compose up` (Redpanda) + DuckDB (see Makefile + README).
#
# Usage:
#   cp example.tfvars terraform.tfvars    # fill in values
#   terraform init
#   terraform plan -var-file=terraform.tfvars
#   terraform apply -var-file=terraform.tfvars

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.40"
    }
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.94"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

provider "snowflake" {
  account  = var.snowflake_account
  username = var.snowflake_username
  role     = var.snowflake_role
}

module "msk" {
  source = "./modules/msk"

  cluster_name       = "${var.project}-msk"
  kafka_version      = "3.6.0"
  broker_node_count  = 3
  broker_instance    = "kafka.m5.large"
  vpc_id             = var.vpc_id
  subnet_ids         = var.private_subnet_ids
  topic_name         = var.topic_name
  topic_partitions   = 12
  retention_ms       = 604800000 # 7 days
}

module "s3_lake" {
  source = "./modules/s3_lake"

  bucket_name = "${var.project}-lake-${var.aws_region}"
  tiers       = ["raw", "curated"]
}

module "snowflake_sink" {
  source = "./modules/snowflake_sink"

  database        = var.snowflake_database
  schema          = "events"
  stage_name      = "${var.project}_stage"
  s3_bucket       = module.s3_lake.bucket_name
  s3_prefix       = "curated/martech_events"
  storage_role    = var.snowflake_storage_role_arn
}

output "kafka_bootstrap_brokers" {
  value     = module.msk.bootstrap_brokers_tls
  sensitive = true
}

output "lake_bucket" {
  value = module.s3_lake.bucket_name
}
