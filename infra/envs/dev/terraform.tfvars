# Dev lake, Glue catalog, Athena, the gold-orders job, and the airport job.
# Account 737334244495, region eu-north-1.
# Lake bucket: ecom-737334244495-dev-lake
# The airport job uses 5 workers for the first test. The 60-day run uses 10.
aws_region  = "eu-north-1"
environment = "dev"
name_prefix = "ecom-737334244495"

enable_networking       = false
enable_data_lake        = true
enable_analytics        = true
enable_glue_jobs        = true
enable_airport_glue_job = true
airport_glue_workers    = 5
enable_relational       = false
enable_nosql            = false
enable_streaming        = false
enable_api              = false
enable_llm              = false
enable_observability    = false

# The partial apply left this module in state. Keep it on so other applies
# do not destroy those resources. The schedule itself stays DISABLED.
enable_airport_scheduler = true
schedule_enabled         = false

# Smallest per-query scan cap the Terraform AWS provider accepts (10 MiB).
# This is the orders workgroup. The airport workgroup is separate.
athena_bytes_scanned_cutoff_per_query = 10485760

# 5 GiB. Airport queries use ecom-737334244495-dev-airports, not the 10 MiB workgroup.
airport_bytes_scanned_cutoff_per_query = 5368709120

# Still required by the root variables. Unused while those modules are off.
# AZs are eu-north-1 so a later opt-in cannot leave the region.
vpc_cidr = "10.10.0.0/16"
private_subnets = {
  a = { az = "eu-north-1a", cidr = "10.10.1.0/24" }
  b = { az = "eu-north-1b", cidr = "10.10.2.0/24" }
}

db_instance_class        = "db.t4g.micro"
db_allocated_storage     = 20
db_engine_version        = "16.8"
db_multi_az              = false
db_backup_retention_days = 1
log_retention_days       = 7
bedrock_model_id         = "amazon.nova-micro-v1:0"
