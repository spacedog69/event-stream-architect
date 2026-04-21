output "storage_integration_name" { value = snowflake_storage_integration.s3.name }
output "stage_name"                { value = snowflake_stage.curated.name }
output "pipe_name"                 { value = snowflake_pipe.load_events.name }
