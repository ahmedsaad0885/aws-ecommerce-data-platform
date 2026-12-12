# Private flight-map site and the Glue job that fills it.
# The bucket is not a website endpoint. CloudFront reads it with Origin
# Access Control. Block Public Access stays on. The job can read two lake
# prefixes and can write only data/ and glue-temp/ on this bucket.
# This module is not the mega airport job and it does not touch gold tables.

variable "name" {
  description = "Name prefix including environment, for example ecom-737334244495-dev."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,30}[a-z0-9]$", var.name))
    error_message = "name must be 3-32 characters: start with a letter, then lowercase letters, digits, or hyphens."
  }
}

variable "aws_region" {
  description = "Region of the map bucket and the Glue job. CloudFront is global and still uses this provider."
  type        = string
}

variable "lake_bucket_name" {
  description = "Lake bucket the export job reads. The job cannot write this bucket."
  type        = string
}

locals {
  bucket_name = "${var.name}-airports-map"
  job_name    = "${var.name}-airports-map-export"
  role_name   = "${var.name}-glue-airports-map"
  origin_id   = "airports-map-s3"
  # Stable AWS-managed ids. CachingOptimized is the long-lived policy for HTML,
  # CSS, and JS. SecurityHeadersPolicy sets HSTS and the nosniff / frame headers.
  caching_optimized_policy_id = "658327ea-f89d-4fab-a63d-7e88639e58f6"
  security_headers_policy_id  = "67f7725c-6f97-4210-82d7-5512b31e9d03"
  script_key                  = "glue-scripts/airports_map_export.py"
  lake_bucket_arn             = "arn:aws:s3:::${var.lake_bucket_name}"
  catalog_account             = data.aws_caller_identity.current.account_id
  job_arn                     = "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:job/${local.job_name}"
  log_group_arn               = "arn:aws:logs:${var.aws_region}:${data.aws_caller_identity.current.account_id}:log-group:/aws-glue/*"
  log_stream_arn              = "arn:aws:logs:${var.aws_region}:${data.aws_caller_identity.current.account_id}:log-group:/aws-glue/*:log-stream:*"
}

data "aws_caller_identity" "current" {}

resource "aws_s3_bucket" "map" {
  bucket = local.bucket_name

  lifecycle {
    precondition {
      condition = (
        length(local.bucket_name) >= 3 &&
        length(local.bucket_name) <= 63 &&
        can(regex("^[a-z0-9][a-z0-9.-]*[a-z0-9]$", local.bucket_name)) &&
        !strcontains(local.bucket_name, "..")
      )
      error_message = "Map bucket name must be a valid S3 general purpose name."
    }
  }
}

resource "aws_s3_bucket_versioning" "map" {
  bucket = aws_s3_bucket.map.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "map" {
  bucket = aws_s3_bucket.map.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_ownership_controls" "map" {
  bucket = aws_s3_bucket.map.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "map" {
  bucket = aws_s3_bucket.map.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "map" {
  bucket = aws_s3_bucket.map.id

  rule {
    id     = "abort-multipart"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  rule {
    id     = "expire-glue-temp"
    status = "Enabled"

    filter {
      prefix = "glue-temp/"
    }

    expiration {
      days = 7
    }

    noncurrent_version_expiration {
      noncurrent_days = 7
    }
  }

  rule {
    id     = "expire-old-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 14
    }
  }
}

resource "aws_cloudfront_origin_access_control" "map" {
  name                              = local.bucket_name
  description                       = "Origin access control for ${local.bucket_name}."
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

resource "aws_cloudfront_cache_policy" "data" {
  name        = "${var.name}-airports-map-data"
  comment     = "Short TTL so a fresh map export shows up without waiting on a long cache."
  default_ttl = 60
  max_ttl     = 120
  min_ttl     = 0

  parameters_in_cache_key_and_forwarded_to_origin {
    enable_accept_encoding_brotli = true
    enable_accept_encoding_gzip   = true

    cookies_config {
      cookie_behavior = "none"
    }

    headers_config {
      header_behavior = "none"
    }

    query_strings_config {
      query_string_behavior = "none"
    }
  }
}

resource "aws_cloudfront_distribution" "map" {
  enabled             = true
  is_ipv6_enabled     = true
  comment             = local.bucket_name
  default_root_object = "index.html"
  price_class         = "PriceClass_100"
  http_version        = "http2"
  retain_on_delete    = false
  wait_for_deployment = true

  origin {
    domain_name              = aws_s3_bucket.map.bucket_regional_domain_name
    origin_id                = local.origin_id
    origin_access_control_id = aws_cloudfront_origin_access_control.map.id
  }

  default_cache_behavior {
    target_origin_id           = local.origin_id
    viewer_protocol_policy     = "redirect-to-https"
    allowed_methods            = ["GET", "HEAD", "OPTIONS"]
    cached_methods             = ["GET", "HEAD"]
    compress                   = true
    cache_policy_id            = local.caching_optimized_policy_id
    response_headers_policy_id = local.security_headers_policy_id
  }

  # /data/* is the snapshot. A minute of cache is enough for playback and short
  # enough that the export workflow's invalidation is a backup, not the only way
  # a viewer sees new JSON.
  ordered_cache_behavior {
    path_pattern               = "/data/*"
    target_origin_id           = local.origin_id
    viewer_protocol_policy     = "redirect-to-https"
    allowed_methods            = ["GET", "HEAD", "OPTIONS"]
    cached_methods             = ["GET", "HEAD"]
    compress                   = true
    cache_policy_id            = aws_cloudfront_cache_policy.data.id
    response_headers_policy_id = local.security_headers_policy_id
  }

  # A missing key comes back as 403 because the origin cannot list the bucket.
  # Do not cache that response, or a viewer who loads the page before the export
  # keeps the empty state after the JSON lands.
  custom_error_response {
    error_code            = 403
    error_caching_min_ttl = 0
  }

  custom_error_response {
    error_code            = 404
    error_caching_min_ttl = 0
  }

  restrictions {
    geo_restriction {
      restriction_type = "none"
    }
  }

  viewer_certificate {
    cloudfront_default_certificate = true
  }

  depends_on = [
    aws_s3_bucket_public_access_block.map,
    aws_s3_bucket_server_side_encryption_configuration.map,
  ]
}

data "aws_iam_policy_document" "bucket" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.map.arn,
      "${aws_s3_bucket.map.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid       = "AllowCloudFrontRead"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.map.arn}/*"]

    principals {
      type        = "Service"
      identifiers = ["cloudfront.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "AWS:SourceArn"
      values   = [aws_cloudfront_distribution.map.arn]
    }
  }
}

resource "aws_s3_bucket_policy" "map" {
  bucket = aws_s3_bucket.map.id
  policy = data.aws_iam_policy_document.bucket.json

  depends_on = [aws_s3_bucket_public_access_block.map]
}

resource "aws_s3_object" "script" {
  bucket                 = aws_s3_bucket.map.id
  key                    = local.script_key
  source                 = "${path.module}/../../../pipelines/airports_map_export.py"
  etag                   = filemd5("${path.module}/../../../pipelines/airports_map_export.py")
  server_side_encryption = "AES256"

  depends_on = [
    aws_s3_bucket_public_access_block.map,
    aws_s3_bucket_server_side_encryption_configuration.map,
    aws_s3_bucket_ownership_controls.map,
  ]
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
      values   = [local.catalog_account]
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
    sid    = "LocateBuckets"
    effect = "Allow"
    actions = [
      "s3:GetBucketLocation",
    ]
    resources = [
      local.lake_bucket_arn,
      aws_s3_bucket.map.arn,
    ]
  }

  # EMRFS lists each parent before it reads a leaf. StringLike * matches
  # the empty string, so a leaf/* entry also matches the leaf itself. The
  # bare parents are still listed. There is no empty prefix, no raw/*, and
  # no gold/*.
  statement {
    sid       = "ListLakePrefixes"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [local.lake_bucket_arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = [
        "raw",
        "raw/",
        "raw/airports",
        "raw/airports/",
        "raw/airports/reference",
        "raw/airports/reference/",
        "raw/airports/reference/airports",
        "raw/airports/reference/airports/*",
        "gold",
        "gold/",
        "gold/airports",
        "gold/airports/",
        "gold/airports/flight_facts",
        "gold/airports/flight_facts/",
        "gold/airports/flight_facts/*",
        "gold/airports/od_matrix",
        "gold/airports/od_matrix/",
        "gold/airports/od_matrix/*",
        "gold/airports/airport_daily_ops",
        "gold/airports/airport_daily_ops/",
        "gold/airports/airport_daily_ops/*",
      ]
    }
  }

  statement {
    sid     = "ReadLakeObjects"
    effect  = "Allow"
    actions = ["s3:GetObject"]
    resources = [
      "${local.lake_bucket_arn}/raw/airports/reference/airports/*",
      "${local.lake_bucket_arn}/gold/airports/*",
    ]
  }

  statement {
    sid       = "ListMapPrefixes"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.map.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = [
        "data",
        "data/",
        "data/*",
        "data/days",
        "data/days/",
        "data/days/*",
        "glue-scripts",
        "glue-scripts/",
        "glue-scripts/*",
        "glue-temp",
        "glue-temp/",
        "glue-temp/*",
      ]
    }
  }

  statement {
    sid     = "ReadMapScript"
    effect  = "Allow"
    actions = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.map.arn}/glue-scripts/*",
    ]
  }

  # JSON snapshots are overwritten with PutObject. This statement cannot delete them.
  statement {
    sid    = "WriteMapData"
    effect = "Allow"
    actions = [
      "s3:PutObject",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      "${aws_s3_bucket.map.arn}/data/*",
    ]
  }

  statement {
    sid    = "WriteMapTemp"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      "${aws_s3_bucket.map.arn}/glue-temp/*",
    ]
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

resource "aws_glue_job" "export" {
  name              = local.job_name
  description       = "Read airport gold Parquet and write compact JSON under data/ for the flight map. Two G.1X workers."
  role_arn          = aws_iam_role.job.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 30
  max_retries       = 0
  execution_class   = "STANDARD"

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.map.bucket}/${local.script_key}"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-disable"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "false"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${aws_s3_bucket.map.bucket}/glue-temp/spark-ui/"
    "--TempDir"                          = "s3://${aws_s3_bucket.map.bucket}/glue-temp/"
    "--lake_bucket"                      = var.lake_bucket_name
    "--map_bucket"                       = aws_s3_bucket.map.bucket
  }

  execution_property {
    max_concurrent_runs = 1
  }

  depends_on = [
    aws_s3_object.script,
    aws_iam_role_policy.job,
  ]
}

output "bucket_name" {
  description = "Private map bucket. CloudFront is the only public reader."
  value       = aws_s3_bucket.map.bucket
}

output "bucket_arn" {
  description = "Map bucket ARN."
  value       = aws_s3_bucket.map.arn
}

output "cloudfront_domain_name" {
  description = "CloudFront domain, without the scheme."
  value       = aws_cloudfront_distribution.map.domain_name
}

output "cloudfront_url" {
  description = "HTTPS URL of the flight map."
  value       = "https://${aws_cloudfront_distribution.map.domain_name}"
}

output "distribution_id" {
  description = "CloudFront distribution id. The export workflow invalidates /data/* on this id."
  value       = aws_cloudfront_distribution.map.id
}

output "job_name" {
  description = "Glue job that writes data/*.json."
  value       = aws_glue_job.export.name
}

output "role_arn" {
  description = "Role the map export job assumes. It is not the mega airport role."
  value       = aws_iam_role.job.arn
}

output "script_location" {
  description = "S3 URI of the export script."
  value       = "s3://${aws_s3_bucket.map.bucket}/${local.script_key}"
}
