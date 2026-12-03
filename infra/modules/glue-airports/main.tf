# Glue job that builds gold/airports from the mega raw NDJSON.
# Its role is separate from the gold-orders role. It can read raw/airports
# and write gold/airports and glue-temp/airports. It cannot write raw,
# gold/orders, or any other prefix.
# No crawler and no trigger.

variable "name" {
  description = "Name prefix including environment, for example ecom-737334244495-dev."
  type        = string
}

variable "aws_region" {
  description = "Region of the lake bucket, the Glue catalog, and this job."
  type        = string
}

variable "lake_bucket_name" {
  description = "Lake bucket that holds raw airports, the job script, and gold Parquet."
  type        = string
}

variable "glue_database_name" {
  description = "Glue database that holds the gold airport tables."
  type        = string
}

variable "number_of_workers" {
  description = "G.1X workers for the airport job, including the driver. 5 is the first-test size. Use 10 for the 60-day run. Glue ETL cannot use fewer than 2."
  type        = number

  validation {
    condition     = var.number_of_workers >= 2 && var.number_of_workers <= 20
    error_message = "number_of_workers must be from 2 to 20."
  }
}

locals {
  job_name       = "${var.name}-airports-mega-gold"
  role_name      = "${var.name}-glue-airports-mega"
  script_key     = "glue-scripts/airports_mega.py"
  library_key    = "glue-scripts/airports_mega_lib.zip"
  raw_prefix     = "raw/airports"
  gold_prefix    = "gold/airports"
  temp_prefix    = "glue-temp/airports"
  scripts_prefix = "glue-scripts"
  bucket_arn     = "arn:aws:s3:::${var.lake_bucket_name}"
  catalog_arn    = "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog"
  database_arn   = "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${var.glue_database_name}"
  job_arn        = "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:job/${local.job_name}"
  log_group_arn  = "arn:aws:logs:${var.aws_region}:${data.aws_caller_identity.current.account_id}:log-group:/aws-glue/*"
  log_stream_arn = "arn:aws:logs:${var.aws_region}:${data.aws_caller_identity.current.account_id}:log-group:/aws-glue/*:log-stream:*"
  gold_tables = [
    "gold_airport_flight_facts",
    "gold_airport_pax_journeys",
    "gold_airport_weather_impact",
    "gold_airport_fuel_by_route",
    "gold_airport_daily_ops",
    "gold_airport_od_matrix",
  ]
  gold_table_arns = [
    for name in local.gold_tables :
    "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.glue_database_name}/${name}"
  ]
}

data "aws_caller_identity" "current" {}

data "archive_file" "library" {
  type        = "zip"
  output_path = "${path.root}/../.build/glue_airports_libs.zip"

  source {
    content  = file("${path.root}/../pipelines/glue_airports.py")
    filename = "glue_airports.py"
  }

  source {
    content  = file("${path.root}/../pipelines/airports_gold.py")
    filename = "airports_gold.py"
  }
}

data "aws_iam_policy_document" "trust" {
  statement {
    sid     = "GlueAssumesThisJob"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = [local.job_arn]
    }
  }
}

data "aws_iam_policy_document" "job" {
  statement {
    sid       = "LocateBucket"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation"]
    resources = [local.bucket_arn]
  }

  # ListBucket is a bucket action. Glue 5 uses EMRFS. EMRFS lists each
  # parent prefix, not only the leaf. StringLike * matches the empty
  # string, so raw/airports/* already matches a list of exactly
  # raw/airports/. The bare parents are still required. There is no empty
  # prefix and no gold/* or raw/*.
  statement {
    sid       = "ListJobPrefixes"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = [
        "raw",
        "raw/",
        "raw/airports",
        "raw/airports/",
        "raw/airports/*",
        "gold",
        "gold/",
        "gold/airports",
        "gold/airports/",
        "gold/airports/*",
        "glue-temp",
        "glue-temp/",
        "glue-temp/airports",
        "glue-temp/airports/",
        "glue-temp/airports/*",
        "glue-scripts",
        "glue-scripts/",
        "glue-scripts/*",
      ]
    }
  }

  statement {
    sid     = "ReadAirportsRaw"
    effect  = "Allow"
    actions = ["s3:GetObject"]
    resources = [
      "${local.bucket_arn}/${local.raw_prefix}/*",
      "${local.bucket_arn}/${local.scripts_prefix}/*",
    ]
  }

  statement {
    sid    = "WriteAirportsGold"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      "${local.bucket_arn}/${local.gold_prefix}/*",
      "${local.bucket_arn}/${local.temp_prefix}/*",
      "${local.bucket_arn}/${local.gold_prefix}/",
      "${local.bucket_arn}/${local.temp_prefix}/",
      "${local.bucket_arn}/${local.gold_prefix}_$folder$",
      "${local.bucket_arn}/${local.temp_prefix}_$folder$",
    ]
  }

  statement {
    sid    = "ReadGoldAirportCatalog"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
    ]
    resources = concat(
      [local.catalog_arn, local.database_arn],
      local.gold_table_arns,
    )
  }

  statement {
    sid    = "UpdateGoldAirportTablesOnly"
    effect = "Allow"
    actions = [
      "glue:UpdateTable",
      "glue:CreatePartition",
      "glue:BatchCreatePartition",
      "glue:UpdatePartition",
      "glue:DeletePartition",
      "glue:BatchDeletePartition",
    ]
    resources = concat(
      [local.catalog_arn, local.database_arn],
      local.gold_table_arns,
    )
  }

  statement {
    sid    = "WriteGlueLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = [
      local.log_group_arn,
      local.log_stream_arn,
    ]
  }
}

resource "aws_iam_role" "job" {
  name                 = local.role_name
  description          = "Assumed by glue.amazonaws.com to run ${local.job_name} only."
  assume_role_policy   = data.aws_iam_policy_document.trust.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "job" {
  name   = "${local.role_name}-inline"
  role   = aws_iam_role.job.id
  policy = data.aws_iam_policy_document.job.json
}

resource "aws_s3_object" "script" {
  bucket                 = var.lake_bucket_name
  key                    = local.script_key
  source                 = "${path.root}/../pipelines/glue_airports_main.py"
  etag                   = filemd5("${path.root}/../pipelines/glue_airports_main.py")
  server_side_encryption = "AES256"
}

resource "aws_s3_object" "library" {
  bucket                 = var.lake_bucket_name
  key                    = local.library_key
  source                 = data.archive_file.library.output_path
  etag                   = data.archive_file.library.output_md5
  server_side_encryption = "AES256"
}

resource "aws_glue_job" "airports" {
  name              = local.job_name
  description       = "Build Snappy Parquet under gold/airports/, partitioned by flight_date. A re-run overwrites only the flight_date partitions in that run."
  role_arn          = aws_iam_role.job.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = var.number_of_workers
  timeout           = 60
  max_retries       = 0
  execution_class   = "STANDARD"

  command {
    name            = "glueetl"
    script_location = "s3://${var.lake_bucket_name}/${local.script_key}"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "false"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${var.lake_bucket_name}/${local.temp_prefix}/spark-ui/"
    "--TempDir"                          = "s3://${var.lake_bucket_name}/${local.temp_prefix}/"
    "--extra-py-files"                   = "s3://${var.lake_bucket_name}/${local.library_key}"
    "--raw_root"                         = "s3://${var.lake_bucket_name}/${local.raw_prefix}/"
    "--gold_root"                        = "s3://${var.lake_bucket_name}/${local.gold_prefix}/"
    "--start_date"                       = "2026-04-01"
    "--days"                             = "1"
    "--skew_mode"                        = "aqe"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  depends_on = [
    aws_s3_object.script,
    aws_s3_object.library,
    aws_iam_role_policy.job,
  ]
}

output "job_name" {
  description = "Glue job name. The manual run workflow starts this name."
  value       = aws_glue_job.airports.name
}

output "role_arn" {
  description = "Role assumed by the airport Glue job."
  value       = aws_iam_role.job.arn
}

output "script_location" {
  description = "S3 URI of the airport Glue entry script."
  value       = "s3://${var.lake_bucket_name}/${local.script_key}"
}

output "number_of_workers" {
  description = "G.1X workers configured on the job. A start-job-run can override this for one run."
  value       = var.number_of_workers
}
