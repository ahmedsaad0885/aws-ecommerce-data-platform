variable "aws_region" {
  description = "Region for every resource in this stack. Keep it aligned with the backend config region."
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment. Selects naming, deletion protection, and the state key you pass at init."
  type        = string

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging, or prod."
  }
}

variable "enable_networking" {
  description = "Create the VPC module. Defaults on so example tfvars stay a full-stack plan. The committed dev tfvars turns this off."
  type        = bool
  default     = true
}

variable "enable_data_lake" {
  description = "Create the S3 lake bucket. Defaults on. The committed dev tfvars enables this and the analytics catalog."
  type        = bool
  default     = true
}

variable "enable_analytics" {
  description = "Create the Glue Data Catalog database, external tables, and the Athena workgroup. Defaults on so example tfvars stay a full-stack plan. Does not create an IAM role, a crawler, or a Glue job. The committed dev tfvars enables this with the data lake."
  type        = bool
  default     = true

  validation {
    condition     = !var.enable_analytics || var.enable_data_lake
    error_message = "enable_analytics requires enable_data_lake."
  }
}

variable "enable_glue_jobs" {
  description = "Upload the gold-orders Glue script and create one Glue job plus the single IAM role that job assumes. Defaults on so example tfvars stay a full-stack plan. The committed dev tfvars turns this on. Does not create a crawler."
  type        = bool
  default     = true

  validation {
    condition     = !var.enable_glue_jobs || (var.enable_data_lake && var.enable_analytics)
    error_message = "enable_glue_jobs requires enable_data_lake and enable_analytics."
  }
}

variable "athena_bytes_scanned_cutoff_per_query" {
  description = "Per-query data scanned limit on the Athena workgroup, in bytes. Athena cancels a query that goes past it. The smallest value the AWS provider accepts is 10485760 (10 MiB). Ignored when analytics is off."
  type        = number
  default     = 10485760

  validation {
    condition     = var.athena_bytes_scanned_cutoff_per_query >= 10485760
    error_message = "athena_bytes_scanned_cutoff_per_query must be at least 10485760 (10 MiB)."
  }
}

variable "airport_bytes_scanned_cutoff_per_query" {
  description = "Per-query data scanned limit on the airport Athena workgroup, in bytes. 5368709120 is 5 GiB. The orders workgroup stays on athena_bytes_scanned_cutoff_per_query. Ignored when analytics is off."
  type        = number
  default     = 5368709120

  validation {
    condition     = var.airport_bytes_scanned_cutoff_per_query >= 10485760
    error_message = "airport_bytes_scanned_cutoff_per_query must be at least 10485760 (10 MiB)."
  }
}

variable "enable_airport_glue_job" {
  description = "Create the airports mega Glue job and its own IAM role. Defaults on. The committed dev tfvars turns this on with the other Glue job. Does not create a crawler."
  type        = bool
  default     = true

  validation {
    condition     = !var.enable_airport_glue_job || (var.enable_data_lake && var.enable_analytics && var.enable_glue_jobs)
    error_message = "enable_airport_glue_job requires enable_data_lake, enable_analytics, and enable_glue_jobs."
  }
}

variable "enable_airport_scheduler" {
  description = "Create the airport daily generator, the Step Functions state machine, and the EventBridge Scheduler schedule. Defaults off. The dev file leaves it off. The scheduler workflow passes true for its own plan. The schedule itself stays DISABLED unless schedule_enabled is true."
  type        = bool
  default     = false

  validation {
    condition     = !var.enable_airport_scheduler || (var.enable_data_lake && var.enable_analytics && var.enable_airport_glue_job)
    error_message = "enable_airport_scheduler requires enable_data_lake, enable_analytics, and enable_airport_glue_job."
  }
}

variable "schedule_enabled" {
  description = "Set the airport daily schedule to ENABLED. Default false creates the schedule as DISABLED. Ignored when enable_airport_scheduler is false."
  type        = bool
  default     = false
}

variable "airport_glue_workers" {
  description = "G.1X workers for the airports Glue job, including the driver. 5 is the first 1-day test. Set this to 10 and apply again before the 60-day run. Minimum is 2."
  type        = number
  default     = 5

  validation {
    condition     = var.airport_glue_workers >= 2 && var.airport_glue_workers <= 20
    error_message = "airport_glue_workers must be from 2 to 20."
  }
}

variable "enable_relational" {
  description = "Create the PostgreSQL instance. Defaults on so example tfvars stay a full-stack plan. The committed dev tfvars turns this off."
  type        = bool
  default     = true

  validation {
    condition     = !var.enable_relational || var.enable_networking
    error_message = "enable_relational requires enable_networking."
  }
}

variable "enable_nosql" {
  description = "Create the DynamoDB catalog table. Defaults on so example tfvars stay a full-stack plan. The committed dev tfvars turns this off."
  type        = bool
  default     = true
}

variable "enable_streaming" {
  description = "Create EventBridge, Kinesis, and Firehose. Defaults on so example tfvars stay a full-stack plan. The committed dev tfvars turns this off."
  type        = bool
  default     = true

  validation {
    condition     = !var.enable_streaming || var.enable_data_lake
    error_message = "enable_streaming requires enable_data_lake."
  }
}

variable "enable_api" {
  description = "Create the API Lambda and HTTP API. Defaults on so example tfvars stay a full-stack plan. The committed dev tfvars turns this off."
  type        = bool
  default     = true

  validation {
    condition     = !var.enable_api || var.enable_nosql
    error_message = "enable_api requires enable_nosql."
  }
}

variable "enable_llm" {
  description = "Create the Bedrock invoke role. Defaults on so example tfvars stay a full-stack plan. The committed dev tfvars turns this off."
  type        = bool
  default     = true
}

variable "enable_observability" {
  description = "Create the alarm topic and alarms. Defaults on so example tfvars stay a full-stack plan. The committed dev tfvars turns this off."
  type        = bool
  default     = true

  validation {
    condition     = !var.enable_observability || (var.enable_relational && var.enable_streaming)
    error_message = "enable_observability requires enable_relational and enable_streaming."
  }
}

variable "name_prefix" {
  description = "Short prefix for resource names. Must be globally unique for the lake bucket before any future apply. Example value is example-ecom."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,21}[a-z0-9]$", var.name_prefix))
    error_message = "Use 3-23 characters: start with a letter, then lowercase letters, digits, or hyphens, and end with a letter or digit."
  }
}

variable "vpc_cidr" {
  description = "IPv4 CIDR for the data VPC. Use a distinct block per environment."
  type        = string

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0))
    error_message = "vpc_cidr must be a valid IPv4 CIDR block."
  }
}

variable "private_subnets" {
  description = "Private subnets for the database. At least two, in different availability zones. Keys are short names such as a and b."
  type = map(object({
    az   = string
    cidr = string
  }))

  validation {
    condition     = length(var.private_subnets) >= 2
    error_message = "Provide at least two private subnets so the database subnet group spans availability zones."
  }
}

variable "db_instance_class" {
  description = "RDS instance class. Examples stay small."
  type        = string
}

variable "db_allocated_storage" {
  description = "Initial PostgreSQL storage in GiB. gp3 starts at 20. Autoscaling ceiling is twice this value."
  type        = number

  validation {
    condition     = var.db_allocated_storage >= 20
    error_message = "PostgreSQL gp3 storage starts at 20 GiB."
  }
}

variable "db_engine_version" {
  description = "PostgreSQL engine version. Confirm the target region still offers this minor before a future apply."
  type        = string
  default     = "16.8"
}

variable "db_multi_az" {
  description = "Run a standby in a second availability zone. The examples turn this on for prod only."
  type        = bool
}

variable "db_backup_retention_days" {
  description = "Automated backup retention. Prod examples use 7 days and can be raised later."
  type        = number

  validation {
    condition     = var.db_backup_retention_days >= 1 && var.db_backup_retention_days <= 35
    error_message = "Backup retention must be between 1 and 35 days."
  }
}

variable "log_retention_days" {
  description = "Retention for the API Lambda log group. Must be a CloudWatch retention value."
  type        = number

  validation {
    condition     = contains([7, 14, 30, 90], var.log_retention_days)
    error_message = "log_retention_days must be 7, 14, 30, or 90."
  }
}

variable "bedrock_model_id" {
  description = "Bedrock foundation model id for review summaries. The account must enable the model before any future invoke. Model ids are retired; treat this as a pin."
  type        = string
  default     = "amazon.nova-micro-v1:0"
}

variable "bedrock_inference_profile_arns" {
  description = "Optional inference-profile ARNs. Leave empty here: those ARNs contain an account id."
  type        = list(string)
  default     = []
}
