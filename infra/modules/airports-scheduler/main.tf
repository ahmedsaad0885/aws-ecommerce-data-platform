# Daily airport pipeline. A Python shell job writes one raw day. A Step
# Functions state machine then runs the existing mega gold job for that same
# day. EventBridge Scheduler can start the state machine at 00:00 UTC
# (02:00 Africa/Cairo). The schedule is created DISABLED unless
# schedule_enabled is true. No crawler and no trigger.

variable "name" {
  description = "Name prefix including environment, for example ecom-737334244495-dev."
  type        = string
}

variable "aws_region" {
  description = "Region of the lake bucket, the Glue jobs, and this state machine."
  type        = string
}

variable "lake_bucket_name" {
  description = "Lake bucket that holds raw airports and the generator script."
  type        = string
}

variable "gold_job_name" {
  description = "Existing Glue Spark job that builds gold/airports for one date."
  type        = string
}

variable "schedule_enabled" {
  description = "ENABLED when true. The schedule is still created when this is false, with state DISABLED, so the pipeline can be applied without starting a daily run."
  type        = bool
  default     = false
}

locals {
  generate_job_name   = "${var.name}-airports-generate-day"
  generate_role_name  = "${var.name}-glue-airports-gen-day"
  states_role_name    = "${var.name}-airports-daily-sfn"
  scheduler_role_name = "${var.name}-airports-daily-sched"
  state_machine_name  = "${var.name}-airports-daily-pipeline"
  schedule_name       = "${var.name}-airports-daily"
  script_key          = "glue-scripts/airports_generate_day.py"
  library_key         = "glue-scripts/airports_generate_day_lib.zip"
  bucket_arn          = "arn:aws:s3:::${var.lake_bucket_name}"
  account_id          = data.aws_caller_identity.current.account_id
  generate_job_arn    = "arn:aws:glue:${var.aws_region}:${local.account_id}:job/${local.generate_job_name}"
  gold_job_arn        = "arn:aws:glue:${var.aws_region}:${local.account_id}:job/${var.gold_job_name}"
  state_machine_arn   = "arn:aws:states:${var.aws_region}:${local.account_id}:stateMachine:${local.state_machine_name}"
  # CreateSchedule validates the trust policy before the schedule exists, so
  # aws:SourceArn is the schedule group, not one schedule name.
  schedule_group_arn = "arn:aws:scheduler:${var.aws_region}:${local.account_id}:schedule-group/default"
  log_group_name     = "/aws/vendedlogs/states/${local.state_machine_name}"
  log_group_arn      = "arn:aws:logs:${var.aws_region}:${local.account_id}:log-group:${local.log_group_name}"
  glue_log_groups = [
    "arn:aws:logs:${var.aws_region}:${local.account_id}:log-group:/aws-glue/python-jobs/output",
    "arn:aws:logs:${var.aws_region}:${local.account_id}:log-group:/aws-glue/python-jobs/error",
  ]
  glue_log_streams = [
    "arn:aws:logs:${var.aws_region}:${local.account_id}:log-group:/aws-glue/python-jobs/output:log-stream:*",
    "arn:aws:logs:${var.aws_region}:${local.account_id}:log-group:/aws-glue/python-jobs/error:log-stream:*",
  ]
  # .sync creates one managed EventBridge rule for Glue job completion.
  # Polling (glue:GetJobRun) still finishes the task if that rule is unused.
  glue_event_rule_arn = "arn:aws:events:${var.aws_region}:${local.account_id}:rule/StepFunctionsGetEventsForGlueJobRule"
  day_prefixes = [
    "raw/airports/passenger_events/dt=*",
    "raw/airports/flight_events/dt=*",
    "raw/airports/fuel_records/dt=*",
    "raw/airports/weather_reports/dt=*",
  ]
  definition = replace(
    replace(
      file("${path.module}/daily.asl.json"),
      "GENERATE_JOB_NAME",
      local.generate_job_name,
    ),
    "GOLD_JOB_NAME",
    var.gold_job_name,
  )
}

data "aws_caller_identity" "current" {}

data "archive_file" "library" {
  type        = "zip"
  output_path = "${path.root}/../.build/glue_airports_generate_day_lib.zip"

  source {
    content  = file("${path.root}/../pipelines/__init__.py")
    filename = "pipelines/__init__.py"
  }

  source {
    content  = file("${path.root}/../pipelines/orders.py")
    filename = "pipelines/orders.py"
  }

  source {
    content  = file("${path.root}/../pipelines/datasets/__init__.py")
    filename = "pipelines/datasets/__init__.py"
  }

  source {
    content  = file("${path.root}/../pipelines/datasets/airports.py")
    filename = "pipelines/datasets/airports.py"
  }

  source {
    content  = file("${path.root}/../pipelines/datasets/common.py")
    filename = "pipelines/datasets/common.py"
  }

  source {
    content  = file("${path.root}/../pipelines/datasets/fuel.py")
    filename = "pipelines/datasets/fuel.py"
  }

  source {
    content  = file("${path.root}/../pipelines/datasets/reference.py")
    filename = "pipelines/datasets/reference.py"
  }
}

data "aws_iam_policy_document" "generate_trust" {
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
      values   = [local.account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = [local.generate_job_arn]
    }
  }
}

data "aws_iam_policy_document" "generate" {
  statement {
    sid       = "LocateBucket"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation"]
    resources = [local.bucket_arn]
  }

  # list_objects_v2 is ListBucket. The prefix condition is the Prefix argument.
  # StringLike * matches across slashes, so dt=* covers dt=YYYY-MM-DD/ and the
  # parts under it. It does not cover raw/, gold/, or another stream.
  statement {
    sid       = "ListOneDay"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = local.day_prefixes
    }
  }

  statement {
    sid     = "ReadOwnScripts"
    effect  = "Allow"
    actions = ["s3:GetObject"]
    resources = [
      "${local.bucket_arn}/${local.script_key}",
      "${local.bucket_arn}/${local.library_key}",
    ]
  }

  statement {
    sid    = "WriteOneDay"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      for prefix in local.day_prefixes : "${local.bucket_arn}/${prefix}"
    ]
  }

  statement {
    sid    = "WritePythonShellLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = concat(local.glue_log_groups, local.glue_log_streams)
  }
}

resource "aws_iam_role" "generate" {
  name                 = local.generate_role_name
  description          = "Assumed by glue.amazonaws.com to run ${local.generate_job_name} only."
  assume_role_policy   = data.aws_iam_policy_document.generate_trust.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "generate" {
  name   = "${local.generate_role_name}-inline"
  role   = aws_iam_role.generate.id
  policy = data.aws_iam_policy_document.generate.json
}

resource "aws_s3_object" "script" {
  bucket                 = var.lake_bucket_name
  key                    = local.script_key
  source                 = "${path.root}/../pipelines/glue_airports_generate_day.py"
  etag                   = filemd5("${path.root}/../pipelines/glue_airports_generate_day.py")
  server_side_encryption = "AES256"
}

resource "aws_s3_object" "library" {
  bucket                 = var.lake_bucket_name
  key                    = local.library_key
  source                 = data.archive_file.library.output_path
  etag                   = data.archive_file.library.output_md5
  server_side_encryption = "AES256"
}

resource "aws_glue_job" "generate_day" {
  name         = local.generate_job_name
  description  = "Python shell. Writes one mega airport day under raw/airports/<stream>/dt=YYYY-MM-DD/ and deletes only that day first."
  role_arn     = aws_iam_role.generate.arn
  glue_version = "3.0"
  max_capacity = 1
  timeout      = 60
  max_retries  = 0

  command {
    name            = "pythonshell"
    python_version  = "3.9"
    script_location = "s3://${var.lake_bucket_name}/${local.script_key}"
  }

  default_arguments = {
    "--job-language"   = "python"
    "--extra-py-files" = "s3://${var.lake_bucket_name}/${local.library_key}"
    "--operating_date" = "auto"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  depends_on = [
    aws_s3_object.script,
    aws_s3_object.library,
    aws_iam_role_policy.generate,
  ]
}

data "aws_iam_policy_document" "states_trust" {
  statement {
    sid     = "StatesAssumesThisMachine"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }

    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = [local.state_machine_arn]
    }
  }
}

data "aws_iam_policy_document" "states" {
  # Job names are fixed in the state machine. Glue allows these actions on a job ARN.
  statement {
    sid    = "RunTheTwoGlueJobs"
    effect = "Allow"
    actions = [
      "glue:StartJobRun",
      "glue:GetJobRun",
      "glue:GetJobRuns",
      "glue:BatchStopJobRun",
    ]
    resources = [
      local.generate_job_arn,
      local.gold_job_arn,
    ]
  }

  statement {
    sid    = "WatchGlueJobEvents"
    effect = "Allow"
    actions = [
      "events:PutRule",
      "events:PutTargets",
      "events:DescribeRule",
    ]
    resources = [local.glue_event_rule_arn]
  }

  statement {
    sid    = "WriteStateMachineLogStream"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = [
      local.log_group_arn,
      "${local.log_group_arn}:*",
    ]
  }

  # CreateLogDelivery, GetLogDelivery, UpdateLogDelivery, DeleteLogDelivery,
  # ListLogDeliveries, PutResourcePolicy, DescribeResourcePolicies, and
  # DescribeLogGroups do not accept a log-group resource ARN. Step Functions
  # logging calls them with Resource "*".
  statement {
    sid    = "DeliverStateMachineLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogDelivery",
      "logs:GetLogDelivery",
      "logs:UpdateLogDelivery",
      "logs:DeleteLogDelivery",
      "logs:ListLogDeliveries",
      "logs:PutResourcePolicy",
      "logs:DescribeResourcePolicies",
      "logs:DescribeLogGroups",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role" "states" {
  name                 = local.states_role_name
  description          = "Assumed by states.amazonaws.com to run ${local.state_machine_name} only."
  assume_role_policy   = data.aws_iam_policy_document.states_trust.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "states" {
  name   = "${local.states_role_name}-inline"
  role   = aws_iam_role.states.id
  policy = data.aws_iam_policy_document.states.json
}

resource "aws_cloudwatch_log_group" "states" {
  name              = local.log_group_name
  retention_in_days = 14
}

resource "aws_sfn_state_machine" "daily" {
  name       = local.state_machine_name
  role_arn   = aws_iam_role.states.arn
  definition = local.definition
  type       = "STANDARD"

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.states.arn}:*"
    include_execution_data = true
    level                  = "ALL"
  }

  depends_on = [
    aws_iam_role_policy.states,
    aws_cloudwatch_log_group.states,
  ]
}

data "aws_iam_policy_document" "scheduler_trust" {
  statement {
    sid     = "SchedulerAssumesThisSchedule"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [local.schedule_group_arn]
    }
  }
}

data "aws_iam_policy_document" "scheduler" {
  statement {
    sid       = "StartTheDailyPipeline"
    effect    = "Allow"
    actions   = ["states:StartExecution"]
    resources = [local.state_machine_arn]
  }
}

resource "aws_iam_role" "scheduler" {
  name                 = local.scheduler_role_name
  description          = "Assumed by scheduler.amazonaws.com to start ${local.state_machine_name} only."
  assume_role_policy   = data.aws_iam_policy_document.scheduler_trust.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "${local.scheduler_role_name}-inline"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}

resource "aws_scheduler_schedule" "daily" {
  name                         = local.schedule_name
  description                  = "00:00 UTC airport day (02:00 Africa/Cairo). Disabled unless schedule_enabled is true."
  schedule_expression          = "cron(0 0 * * ? *)"
  schedule_expression_timezone = "UTC"
  state                        = var.schedule_enabled ? "ENABLED" : "DISABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sfn_state_machine.daily.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = "{}"

    retry_policy {
      maximum_event_age_in_seconds = 3600
      maximum_retry_attempts       = 2
    }
  }
}

output "generate_job_name" {
  description = "Python shell job that writes one raw airport day."
  value       = aws_glue_job.generate_day.name
}

output "generate_role_arn" {
  description = "Role the Python shell job assumes."
  value       = aws_iam_role.generate.arn
}

output "state_machine_arn" {
  description = "State machine that runs the generator and then the gold job."
  value       = aws_sfn_state_machine.daily.arn
}

output "state_machine_name" {
  description = "State machine name. The manual run workflow starts this name."
  value       = aws_sfn_state_machine.daily.name
}

output "schedule_name" {
  description = "EventBridge Scheduler schedule name."
  value       = aws_scheduler_schedule.daily.name
}

output "schedule_state" {
  description = "ENABLED or DISABLED. DISABLED is the apply default."
  value       = aws_scheduler_schedule.daily.state
}

output "schedule_expression" {
  description = "Cron expression. 00:00 UTC is 02:00 in Africa/Cairo."
  value       = aws_scheduler_schedule.daily.schedule_expression
}
