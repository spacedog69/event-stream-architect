project                    = "event-stream-architect"
aws_region                 = "ap-southeast-2"
vpc_id                     = "vpc-xxxxxxxx"
private_subnet_ids         = ["subnet-aaa", "subnet-bbb", "subnet-ccc"]
topic_name                 = "martech_events"

snowflake_account          = "xy12345.ap-southeast-2"
snowflake_username         = "svc_esa_loader"
snowflake_role             = "SYSADMIN"
snowflake_database         = "MARTECH"
snowflake_storage_role_arn = "arn:aws:iam::123456789012:role/snowflake-esa-storage"
