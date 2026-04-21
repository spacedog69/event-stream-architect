# Snowflake-side sink: storage integration + external stage + Snowpipe
# that continuously loads curated Parquet into a raw events table.
#
# Assumes the S3 bucket + IAM trust relationship already exist.

resource "snowflake_storage_integration" "s3" {
  name    = upper(replace("${var.stage_name}_INT", "-", "_"))
  type    = "EXTERNAL_STAGE"
  enabled = true

  storage_provider         = "S3"
  storage_aws_role_arn     = var.storage_role
  storage_allowed_locations = [
    "s3://${var.s3_bucket}/${var.s3_prefix}/"
  ]
}

resource "snowflake_schema" "events" {
  database = var.database
  name     = upper(var.schema)
}

resource "snowflake_table" "raw_events" {
  database = var.database
  schema   = snowflake_schema.events.name
  name     = "RAW_MARTECH_EVENTS"

  column { name = "EVENT_ID"     type = "STRING" }
  column { name = "EVENT_TS"     type = "TIMESTAMP_NTZ" }
  column { name = "EVENT_TYPE"   type = "STRING" }
  column { name = "USER_ID"      type = "STRING" }
  column { name = "SESSION_ID"   type = "STRING" }
  column { name = "SOURCE"       type = "STRING" }
  column { name = "MEDIUM"       type = "STRING" }
  column { name = "CAMPAIGN"     type = "STRING" }
  column { name = "DEVICE_TYPE"  type = "STRING" }
  column { name = "COUNTRY"      type = "STRING" }
  column { name = "REVENUE_AUD"  type = "NUMBER(12,2)" }
  column { name = "PROPERTIES"   type = "VARIANT" }
  column { name = "INGESTED_AT"  type = "TIMESTAMP_NTZ" }
}

resource "snowflake_stage" "curated" {
  name                = upper(var.stage_name)
  database            = var.database
  schema              = snowflake_schema.events.name
  url                 = "s3://${var.s3_bucket}/${var.s3_prefix}/"
  storage_integration = snowflake_storage_integration.s3.name
  file_format         = "TYPE = PARQUET"
}

resource "snowflake_pipe" "load_events" {
  name           = "${upper(var.stage_name)}_PIPE"
  database       = var.database
  schema         = snowflake_schema.events.name
  auto_ingest    = true
  copy_statement = <<-SQL
    COPY INTO ${var.database}.${snowflake_schema.events.name}.${snowflake_table.raw_events.name}
    FROM @${var.database}.${snowflake_schema.events.name}.${upper(var.stage_name)}
    FILE_FORMAT = (TYPE = PARQUET)
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  SQL
}
