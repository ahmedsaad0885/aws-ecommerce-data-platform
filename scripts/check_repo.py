#!/usr/bin/env python3
"""Structure checks that do not need AWS credentials.

Confirms required scaffold paths exist, JSON and NDJSON parse, relative
markdown links resolve, obvious secret material is absent, and the
committed dev config stays a lake, catalog, and gold-orders job in eu-north-1.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

REQUIRED = [
    "README.md",
    "CONTRIBUTING.md",
    "docs/architecture.md",
    "docs/data-model.md",
    "infra/main.tf",
    "infra/envs/dev/terraform.tfvars.example",
    "infra/envs/dev/backend.hcl.example",
    "infra/envs/dev/terraform.tfvars",
    "infra/envs/dev/backend.hcl",
    "infra/envs/staging/terraform.tfvars.example",
    "infra/envs/staging/backend.hcl.example",
    "infra/envs/prod/terraform.tfvars.example",
    "infra/envs/prod/backend.hcl.example",
    "data/schemas/json/order_event.schema.json",
    "data/schemas/json/review.schema.json",
    "data/schemas/json/product_catalog_item.schema.json",
    "data/schemas/avro/order_event.avsc",
    "data/schemas/sql/ops_postgres.sql",
    "data/schemas/sql/gold.sql",
    "data/samples/order_events.ndjson",
    "data/samples/reviews.ndjson",
    "data/samples/product_catalog.ndjson",
    "data/schemas/json/customer.schema.json",
    "data/schemas/json/airport.schema.json",
    "data/schemas/json/airline.schema.json",
    "data/schemas/json/aircraft_type.schema.json",
    "data/schemas/json/aircraft.schema.json",
    "data/schemas/json/flight_event.schema.json",
    "data/schemas/json/passenger_event.schema.json",
    "data/schemas/json/weather_report.schema.json",
    "data/schemas/json/fuel_record.schema.json",
    "data/schemas/avro/flight_event.avsc",
    "data/schemas/avro/passenger_event.avsc",
    "data/schemas/avro/weather_report.avsc",
    "data/schemas/avro/fuel_record.avsc",
    "data/samples/ecom/manifest.json",
    "data/samples/ecom/order_events.ndjson",
    "data/samples/airports/manifest.json",
    "data/samples/airports/flight_events.ndjson",
    "data/samples/airports/fuel_records.ndjson",
    "data/samples/airports/passenger_events.ndjson",
    "data/samples/airports/weather_reports.ndjson",
    "docs/datasets.md",
    "docs/airport-data-model.md",
    "docs/airport-mega-dataset.md",
    "services/api/src/handler.py",
    "services/llm/src/summarize.py",
    ".github/workflows/dev-data-lake.yml",
    ".github/workflows/land-dev-raw.yml",
    ".github/workflows/land-dev-airports.yml",
    "scripts/land_dev_raw.py",
    "scripts/land_dev_airports.py",
    "docs/airport-landing.md",
    "pipelines/datasets/landing.py",
    "pipelines/tests/test_lake_layout.py",
    "scripts/dev_state_bucket.sh",
    "scripts/check_dev_plan.py",
    "scripts/check_catalog_contract.py",
    "docs/analytics.md",
    "docs/landing-data.md",
    "docs/gold-orders-job.md",
    "infra/modules/analytics/tables.json",
    "infra/modules/analytics/queries.json",
    "infra/modules/glue-jobs/main.tf",
    "infra/modules/glue-airports/main.tf",
    "infra/modules/analytics/airport_gold_tables.json",
    "pipelines/glue_gold_orders.py",
    "pipelines/glue_job_main.py",
    "pipelines/airports_gold.py",
    "pipelines/glue_airports.py",
    "pipelines/glue_airports_main.py",
    "docs/airport-mega-job.md",
    "docs/airport-scheduler.md",
    "pipelines/glue_airports_generate_day.py",
    "infra/modules/airports-scheduler/main.tf",
    "infra/modules/airports-scheduler/daily.asl.json",
    ".github/workflows/dev-airports-scheduler.yml",
    ".github/workflows/dev-airports-scheduler-run.yml",
    ".github/workflows/dev-glue-job.yml",
    ".github/workflows/dev-glue-job-run.yml",
    ".github/workflows/dev-airports-glue.yml",
    ".github/workflows/dev-airports-glue-run.yml",
    ".github/workflows/dev-airports.yml",
    "pipelines/airports_map_export.py",
    "pipelines/tests/test_airports_map_export.py",
    "apps/airports-map/index.html",
    "apps/airports-map/styles.css",
    "apps/airports-map/app.js",
    "infra/modules/airports-map/main.tf",
    "infra/airports-map/main.tf",
    "infra/airports-map/envs/dev/terraform.tfvars",
    "infra/airports-map/envs/dev/backend.hcl",
    ".github/workflows/dev-airports-map.yml",
    ".github/workflows/dev-airports-map-export.yml",
    "docs/airport-map.md",
    "scripts/check_airports_map.py",
    "scripts/check_airports_map_plan.py",
]

SKIP_DIRS = {".git", ".terraform", ".venv", "venv", "__pycache__", ".build"}
TEXT_SUFFIXES = {
    ".md",
    ".tf",
    ".py",
    ".json",
    ".sql",
    ".yml",
    ".yaml",
    ".avsc",
    ".ndjson",
    ".example",
    ".hcl",
    ".txt",
    ".tfvars",
}
LINK = re.compile(r"\[[^\]]*\]\(([^)]+)\)")
SECRETS = [
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"-----BEGIN (?:RSA |OPENSSH )?PRIVATE KEY-----"),
    re.compile(r"aws_secret_access_key\s*=\s*['\"][A-Za-z0-9/+=]{20,}"),
]


def _rel(path: Path) -> str:
    return str(path.relative_to(ROOT))


def _iter_files():
    for path in ROOT.rglob("*"):
        if not path.is_file():
            continue
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        yield path


def check_required() -> list[str]:
    errors = []
    for item in REQUIRED:
        if not (ROOT / item).is_file():
            errors.append(f"missing required file: {item}")
    return errors


def check_json() -> list[str]:
    errors = []
    for path in _iter_files():
        name = path.name
        if path.suffix == ".json" or name.endswith(".avsc") or name.endswith(".ndjson"):
            text = path.read_text(encoding="utf-8")
            try:
                if name.endswith(".ndjson"):
                    for number, line in enumerate(text.splitlines(), start=1):
                        if line.strip():
                            json.loads(line)
                else:
                    json.loads(text)
            except json.JSONDecodeError as exc:
                errors.append(f"invalid JSON {_rel(path)}:{exc.lineno}: {exc.msg}")
    return errors


def check_links() -> list[str]:
    errors = []
    for path in _iter_files():
        if path.suffix != ".md":
            continue
        for match in LINK.finditer(path.read_text(encoding="utf-8")):
            raw = match.group(1).strip().split()[0].strip("<>")
            if raw.startswith(("http://", "https://", "mailto:")):
                continue
            target = raw.split("#", 1)[0]
            if not target:
                continue
            resolved = (path.parent / target).resolve()
            if not resolved.exists():
                errors.append(f"broken link {_rel(path)} -> {raw}")
    return errors


DEV_TFVARS = {
    "aws_region": "eu-north-1",
    "environment": "dev",
    "name_prefix": "ecom-737334244495",
    "enable_networking": "false",
    "enable_data_lake": "true",
    "enable_analytics": "true",
    "enable_glue_jobs": "true",
    "enable_airport_glue_job": "true",
    "airport_glue_workers": "5",
    "enable_airport_scheduler": "false",
    "schedule_enabled": "false",
    "athena_bytes_scanned_cutoff_per_query": "10485760",
    "airport_bytes_scanned_cutoff_per_query": "5368709120",
    "enable_relational": "false",
    "enable_nosql": "false",
    "enable_streaming": "false",
    "enable_api": "false",
    "enable_llm": "false",
    "enable_observability": "false",
}

DEV_BACKEND = {
    "bucket": "ecom-737334244495-dev-tfstate",
    "key": "ecommerce-data-platform/dev/terraform.tfstate",
    "region": "eu-north-1",
    "encrypt": "true",
    "use_lockfile": "true",
}


def _assignments(text: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].strip()
        match = re.match(r"^([A-Za-z0-9_]+)\s*=\s*(.+)$", line)
        if not match:
            continue
        found[match.group(1)] = match.group(2).strip().strip('"').strip("'")
    return found


def scope_errors(tfvars: str, backend: str) -> list[str]:
    errors = []
    tf_values = _assignments(tfvars)
    be_values = _assignments(backend)

    for key, expected in DEV_TFVARS.items():
        actual = tf_values.get(key)
        if actual != expected:
            errors.append(f"terraform.tfvars {key}={actual!r}, expected {expected!r}")
    if "us-east-1" in tfvars or "us-east-1" in backend:
        errors.append("dev tfvars and backend.hcl must not use us-east-1")
    for az in ("eu-north-1a", "eu-north-1b"):
        if az not in tfvars:
            errors.append(f"terraform.tfvars missing {az}")

    lake = f"{tf_values.get('name_prefix', '')}-{tf_values.get('environment', '')}-lake"
    if lake != "ecom-737334244495-dev-lake":
        errors.append(f"lake bucket would be {lake!r}")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", lake):
        errors.append(f"lake bucket name is not a valid S3 name: {lake!r}")

    for key, expected in DEV_BACKEND.items():
        actual = be_values.get(key)
        if actual != expected:
            errors.append(f"backend.hcl {key}={actual!r}, expected {expected!r}")
    state_bucket = be_values.get("bucket", "")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", state_bucket):
        errors.append(f"state bucket name is not a valid S3 name: {state_bucket!r}")
    if re.search(r"dynamodb_table", backend):
        errors.append("dev backend.hcl must not set a DynamoDB lock table")
    return errors


def check_dev_lake_scope() -> list[str]:
    tfvars_path = ROOT / "infra/envs/dev/terraform.tfvars"
    backend_path = ROOT / "infra/envs/dev/backend.hcl"
    if not tfvars_path.is_file() or not backend_path.is_file():
        return []
    return scope_errors(
        tfvars_path.read_text(encoding="utf-8"),
        backend_path.read_text(encoding="utf-8"),
    )


def check_dev_workflow() -> list[str]:
    path = ROOT / ".github/workflows/dev-data-lake.yml"
    if not path.is_file():
        return []
    text = path.read_text(encoding="utf-8")
    errors = []
    for banned in ("id-token:", "role-to-assume", "\npush:"):
        if banned in text:
            errors.append(f"dev-data-lake workflow contains {banned.strip()!r}")
    for required in (
        "workflow_dispatch:",
        "pull_request:",
        "apply-dev-analytics",
        "check_dev_plan.py",
        "--require-lake-noop",
        "--require-analytics",
        "--require-glue-job",
        "ecom-737334244495-dev-lake",
        "force-skip-oidc",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "eu-north-1",
    ):
        if required not in text:
            errors.append(f"dev-data-lake workflow is missing {required}")
    if text.count("terraform -chdir=infra apply") != 1:
        errors.append("dev-data-lake workflow must contain exactly one terraform apply")
    if "confirm == 'apply-dev-lake'" in text or 'confirm == "apply-dev-lake"' in text:
        errors.append("dev-data-lake workflow must not apply on the retired confirm string apply-dev-lake")
    if "check_lake_plan.py" in text:
        errors.append("dev-data-lake workflow still calls check_lake_plan.py")
    return errors


def check_land_workflow() -> list[str]:
    path = ROOT / ".github/workflows/land-dev-raw.yml"
    if not path.is_file():
        return []
    text = path.read_text(encoding="utf-8")
    errors = []
    for banned in (
        "id-token:",
        "role-to-assume",
        "terraform",
        "s3 rm",
        "s3 sync",
        "--delete",
        "ecom-737334244495-dev-tfstate",
    ):
        if banned in text:
            errors.append(f"land-dev-raw workflow contains {banned.strip()!r}")
    required_lines = (
        "if: github.event_name == 'pull_request' || (github.event_name == 'workflow_dispatch' && github.event.inputs.confirm != 'land-dev-raw')",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'land-dev-raw' && github.ref != 'refs/heads/main'",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'land-dev-raw' && github.ref == 'refs/heads/main'",
        "python3 scripts/land_dev_raw.py plan --scale test --seed 42",
        "python3 -m pipelines.datasets ecom --scale beefy --seed 42 --output data/generated/ecom",
        "python3 scripts/land_dev_raw.py upload --input data/generated/ecom",
    )
    for required in required_lines:
        if required not in text:
            errors.append(f"land-dev-raw workflow is missing {required}")
    for required in (
        "workflow_dispatch:",
        "pull_request:",
        "force-skip-oidc",
        "allowed-account-ids",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "LAND_DEV_RAW_CONFIRM",
        "eu-north-1",
        "737334244495",
    ):
        if required not in text:
            errors.append(f"land-dev-raw workflow is missing {required}")
    if text.count("land_dev_raw.py upload") != 1:
        errors.append("land-dev-raw workflow must contain exactly one upload command")
    if text.count("land_dev_raw.py plan") != 1:
        errors.append("land-dev-raw workflow must contain exactly one plan command")
    return errors


def check_airport_land_workflow() -> list[str]:
    path = ROOT / ".github/workflows/land-dev-airports.yml"
    if not path.is_file():
        return []
    text = path.read_text(encoding="utf-8")
    errors = []
    for banned in (
        "pull_request:",
        "id-token:",
        "role-to-assume",
        "terraform",
        "ecom-737334244495-dev-tfstate",
        "s3 rm",
        "s3 sync",
        "--delete",
        "gold/",
    ):
        if banned in text:
            errors.append(f"land-dev-airports workflow contains {banned.strip()!r}")
    for required in (
        "name: Dev airports land",
        "workflow_dispatch:",
        "land-dev-airports",
        "start_date:",
        'default: "2026-04-01"',
        "days:",
        'default: "2"',
        "max-parallel: 20",
        "--reference-only",
        "--skip-reference",
        "--scale mega",
        "--seed 42",
        "scripts/land_dev_airports.py upload-reference",
        "scripts/land_dev_airports.py upload-day",
        "scripts/land_dev_airports.py summarize",
        "eu-north-1",
        "737334244495",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "force-skip-oidc",
        "refs/heads/main",
        "if: github.event.inputs.confirm == 'land-dev-airports' && github.ref != 'refs/heads/main'",
        "if: github.event.inputs.confirm == 'land-dev-airports' && github.ref == 'refs/heads/main'",
    ):
        if required not in text:
            errors.append(f"land-dev-airports workflow is missing {required}")
    return errors


def check_airport_workflow() -> list[str]:
    path = ROOT / ".github/workflows/dev-airports.yml"
    if not path.is_file():
        return []
    text = path.read_text(encoding="utf-8")
    errors = []
    for banned in ("id-token:", "role-to-assume", "\npush:", "aws_iam_role"):
        if banned in text:
            errors.append(f"dev-airports workflow contains {banned.strip()!r}")
    for required in (
        "pull_request:",
        "workflow_dispatch:",
        "apply-dev-airports",
        "check_dev_plan.py",
        "--require-airports",
        "ecom-737334244495-dev-lake",
        "force-skip-oidc",
        "allowed-account-ids",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "eu-north-1",
        "737334244495",
        "refs/heads/main",
        "if: github.event_name == 'pull_request' || (github.event_name == 'workflow_dispatch' && github.event.inputs.confirm != 'apply-dev-airports')",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'apply-dev-airports' && github.ref != 'refs/heads/main'",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'apply-dev-airports' && github.ref == 'refs/heads/main'",
    ):
        if required not in text:
            errors.append(f"dev-airports workflow is missing {required}")
    if text.count("terraform -chdir=infra apply") != 1:
        errors.append("dev-airports workflow must contain exactly one terraform apply")
    return errors


# EMRFS lists the parents gold and glue-temp, with and without a slash,
# before it writes gold/orders. StringLike * matches empty, so prefix/*
# already covers prefix/. No empty prefix and no gold/*.
GLUE_LIST_PREFIXES = (
    "local.raw_prefix",
    '"${local.raw_prefix}/"',
    '"${local.raw_prefix}/*"',
    '"gold"',
    '"gold/"',
    "local.gold_prefix",
    '"${local.gold_prefix}/"',
    '"${local.gold_prefix}/*"',
    '"glue-temp"',
    '"glue-temp/"',
    "local.temp_prefix",
    '"${local.temp_prefix}/"',
    '"${local.temp_prefix}/*"',
    "local.scripts_prefix",
    '"${local.scripts_prefix}/"',
    '"${local.scripts_prefix}/*"',
)
GLUE_WRITE_RESOURCES = (
    '"${local.bucket_arn}/${local.gold_prefix}/*"',
    '"${local.bucket_arn}/${local.temp_prefix}/*"',
    '"${local.bucket_arn}/${local.gold_prefix}/"',
    '"${local.bucket_arn}/${local.temp_prefix}/"',
    '"${local.bucket_arn}/${local.gold_prefix}_$folder$"',
    '"${local.bucket_arn}/${local.temp_prefix}_$folder$"',
)


def _statement_block(module: str, sid: str) -> str:
    match = re.search(rf'sid\s+=\s+"{re.escape(sid)}"', module)
    if match is None:
        return ""
    rest = module[match.start() :]
    nxt = re.search(r"\n  statement \{", rest[1:])
    if nxt is not None:
        return rest[: nxt.start() + 1]
    return rest


def _list_values(block: str) -> list[str]:
    match = re.search(r"values = \[(.*?)\]", block, re.DOTALL)
    if match is None:
        return []
    values = []
    for line in match.group(1).splitlines():
        text = line.split("#", 1)[0].strip().rstrip(",")
        if text:
            values.append(text)
    return values


def glue_role_policy_errors(module: str | None = None) -> list[str]:
    """The gold-orders inline policy may list only this job's prefixes."""
    if module is None:
        path = ROOT / "infra/modules/glue-jobs/main.tf"
        if not path.is_file():
            return ["glue-jobs module is missing"]
        module = path.read_text(encoding="utf-8")
    errors = []
    listing = _statement_block(module, "ListJobPrefixes")
    if not listing:
        return ["glue role policy is missing ListJobPrefixes"]
    if 'actions   = ["s3:ListBucket"]' not in listing and 'actions = ["s3:ListBucket"]' not in listing:
        errors.append("ListJobPrefixes must allow only s3:ListBucket")
    if "s3:GetObject" in listing or "s3:*" in listing or "s3:ListBucket*" in listing:
        errors.append("ListJobPrefixes allows an action other than s3:ListBucket")
    if "resources = [local.bucket_arn]" not in listing:
        errors.append("ListBucket must be granted on the lake bucket ARN only")
    if "${local.bucket_arn}/*" in listing or 'resources = ["*"]' in listing:
        errors.append("ListBucket must not use an object wildcard or a resource star")
    if 'test     = "StringLike"' not in listing or 'variable = "s3:prefix"' not in listing:
        errors.append("ListBucket must be conditioned on StringLike s3:prefix")
    values = _list_values(listing)
    if tuple(values) != GLUE_LIST_PREFIXES:
        errors.append(
            "ListBucket prefixes must be the four job folders plus the EMRFS "
            f"parents gold and glue-temp, found {values}"
        )
    locate = _statement_block(module, "LocateBucket")
    if 'actions   = ["s3:GetBucketLocation"]' not in locate or "resources = [local.bucket_arn]" not in locate:
        errors.append("GetBucketLocation must stay on the lake bucket ARN with no prefix condition")
    if "s3:prefix" in locate:
        errors.append("GetBucketLocation must not require s3:prefix")
    writing = _statement_block(module, "WriteGoldAndTemp")
    for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"):
        if action not in writing:
            errors.append(f"WriteGoldAndTemp is missing {action}")
    if "s3:*" in writing or "s3:DeleteObject" not in writing:
        errors.append("WriteGoldAndTemp must keep DeleteObject and must not use s3:*")
    for resource in GLUE_WRITE_RESOURCES:
        if resource not in writing:
            errors.append(f"WriteGoldAndTemp is missing {resource}")
    if '"${local.bucket_arn}/${local.raw_prefix}' in writing or '"${local.bucket_arn}/gold/' in writing:
        errors.append("WriteGoldAndTemp must not grant raw/ or the parent gold/ prefix")
    return errors


AIRPORT_GLUE_LIST_PREFIXES = (
    '"raw"',
    '"raw/"',
    '"raw/airports"',
    '"raw/airports/"',
    '"raw/airports/*"',
    '"gold"',
    '"gold/"',
    '"gold/airports"',
    '"gold/airports/"',
    '"gold/airports/*"',
    '"glue-temp"',
    '"glue-temp/"',
    '"glue-temp/airports"',
    '"glue-temp/airports/"',
    '"glue-temp/airports/*"',
    '"glue-scripts"',
    '"glue-scripts/"',
    '"glue-scripts/*"',
)
AIRPORT_GLUE_WRITE_RESOURCES = (
    '"${local.bucket_arn}/${local.gold_prefix}/*"',
    '"${local.bucket_arn}/${local.temp_prefix}/*"',
    '"${local.bucket_arn}/${local.gold_prefix}/"',
    '"${local.bucket_arn}/${local.temp_prefix}/"',
    '"${local.bucket_arn}/${local.gold_prefix}_$folder$"',
    '"${local.bucket_arn}/${local.temp_prefix}_$folder$"',
)


def airport_glue_role_policy_errors(module: str | None = None) -> list[str]:
    """The airport role lists raw/airports parents and writes only gold/airports."""
    if module is None:
        path = ROOT / "infra/modules/glue-airports/main.tf"
        if not path.is_file():
            return ["glue-airports module is missing"]
        module = path.read_text(encoding="utf-8")
    errors = []
    listing = _statement_block(module, "ListJobPrefixes")
    if not listing:
        return ["airport glue role policy is missing ListJobPrefixes"]
    if 'actions   = ["s3:ListBucket"]' not in listing and 'actions = ["s3:ListBucket"]' not in listing:
        errors.append("airport ListJobPrefixes must allow only s3:ListBucket")
    if "s3:GetObject" in listing or "s3:*" in listing:
        errors.append("airport ListJobPrefixes allows an action other than s3:ListBucket")
    if "resources = [local.bucket_arn]" not in listing:
        errors.append("airport ListBucket must be granted on the lake bucket ARN only")
    values = _list_values(listing)
    if tuple(values) != AIRPORT_GLUE_LIST_PREFIXES:
        errors.append(f"airport ListBucket prefixes drifted: {values}")
    if '""' in values or '"gold/*"' in values or '"raw/*"' in values or '"raw/order-events"' in values:
        errors.append("airport ListBucket includes an empty prefix, gold/*, raw/*, or orders")
    writing = _statement_block(module, "WriteAirportsGold")
    for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"):
        if action not in writing:
            errors.append(f"WriteAirportsGold is missing {action}")
    if "s3:*" in writing:
        errors.append("WriteAirportsGold must not use s3:*")
    for resource in AIRPORT_GLUE_WRITE_RESOURCES:
        if resource not in writing:
            errors.append(f"WriteAirportsGold is missing {resource}")
    if "raw/airports" in writing or "gold/orders" in writing or '"${local.bucket_arn}/gold/*"' in writing:
        errors.append("WriteAirportsGold must not grant raw/airports or gold/orders or gold/*")
    reading = _statement_block(module, "ReadAirportsRaw")
    if '"${local.bucket_arn}/${local.raw_prefix}/*"' not in reading:
        errors.append("ReadAirportsRaw must read raw/airports/*")
    if "s3:PutObject" in reading or "s3:DeleteObject" in reading:
        errors.append("ReadAirportsRaw must not write")
    if 'resource "aws_glue_crawler"' in module:
        errors.append("glue-airports module must not declare a crawler")
    if module.count('resource "aws_iam_role"') != 1:
        errors.append("glue-airports module must declare exactly one IAM role")
    if module.count('resource "aws_glue_job"') != 1:
        errors.append("glue-airports module must declare exactly one Glue job")
    return errors


def check_airport_glue_workflows() -> list[str]:
    errors = []
    apply_path = ROOT / ".github/workflows/dev-airports-glue.yml"
    run_path = ROOT / ".github/workflows/dev-airports-glue-run.yml"
    if not apply_path.is_file() or not run_path.is_file():
        return ["airport glue workflows are missing"]
    apply = apply_path.read_text(encoding="utf-8")
    run = run_path.read_text(encoding="utf-8")
    for label, text in (("dev-airports-glue", apply), ("dev-airports-glue-run", run)):
        for banned in ("id-token:", "role-to-assume", "\npush:", "aws s3 ", "--expected-bucket-owner"):
            if banned in text:
                errors.append(f"{label} workflow contains {banned.strip()!r}")
        for required in (
            "workflow_dispatch:",
            "force-skip-oidc",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "eu-north-1",
            "737334244495",
            "refs/heads/main",
        ):
            if required not in text:
                errors.append(f"{label} workflow is missing {required}")
    for required in (
        "name: Dev airports Glue job",
        "pull_request:",
        "apply-dev-airports-glue-job",
        "check_dev_plan.py",
        "--require-airports-glue",
        "ecom-737334244495-dev-lake",
        "ecom-737334244495-dev-airports-mega-gold",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'apply-dev-airports-glue-job' && github.ref != 'refs/heads/main'",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'apply-dev-airports-glue-job' && github.ref == 'refs/heads/main'",
    ):
        if required not in apply:
            errors.append(f"dev-airports-glue workflow is missing {required}")
    if apply.count("terraform -chdir=infra apply") != 1:
        errors.append("dev-airports-glue workflow must contain exactly one terraform apply")
    if "terraform -chdir=infra apply" in run or "terraform apply" in run:
        errors.append("dev-airports-glue-run workflow must not terraform apply")
    if run.count("aws glue start-job-run") != 1:
        errors.append("dev-airports-glue-run workflow must contain exactly one start-job-run")
    for required in (
        "name: Dev airports Glue job run",
        "start-dev-airports-glue",
        "ecom-737334244495-dev-airports-mega-gold",
        "start_date",
        "2026-04-01",
        "skew_mode",
        "aqe",
        "DPUSeconds",
        "SUCCEEDED",
        "pull_request:",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'start-dev-airports-glue' && github.ref != 'refs/heads/main'",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'start-dev-airports-glue' && github.ref == 'refs/heads/main'",
    ):
        if required not in run:
            errors.append(f"dev-airports-glue-run workflow is missing {required}")
    module = (ROOT / "infra/modules/glue-airports/main.tf").read_text(encoding="utf-8")
    for required in ('"5.0"', '"G.1X"', "${var.name}-airports-mega-gold", "timeout           = 60"):
        if required not in module:
            errors.append(f"glue-airports module is missing {required}")
    errors.extend(airport_glue_role_policy_errors(module))
    return errors


def check_airport_scheduler_workflows() -> list[str]:
    errors = []
    apply_path = ROOT / ".github/workflows/dev-airports-scheduler.yml"
    run_path = ROOT / ".github/workflows/dev-airports-scheduler-run.yml"
    module_path = ROOT / "infra/modules/airports-scheduler/main.tf"
    asl_path = ROOT / "infra/modules/airports-scheduler/daily.asl.json"
    if not apply_path.is_file() or not run_path.is_file() or not module_path.is_file() or not asl_path.is_file():
        return ["airport scheduler workflows are missing"]
    apply = apply_path.read_text(encoding="utf-8")
    run = run_path.read_text(encoding="utf-8")
    module = module_path.read_text(encoding="utf-8")
    asl = asl_path.read_text(encoding="utf-8")
    for label, text in (("dev-airports-scheduler", apply), ("dev-airports-scheduler-run", run)):
        for banned in ("id-token:", "role-to-assume", "\npush:", "aws s3 ", "--expected-bucket-owner"):
            if banned in text:
                errors.append(f"{label} workflow contains {banned.strip()!r}")
        for required in (
            "workflow_dispatch:",
            "force-skip-oidc",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "eu-north-1",
            "737334244495",
            "refs/heads/main",
        ):
            if required not in text:
                errors.append(f"{label} workflow is missing {required}")
    for required in (
        "name: Dev airports scheduler",
        "pull_request:",
        "apply-dev-airports-scheduler",
        "schedule_enabled",
        "check_dev_plan.py",
        "--require-airports-scheduler",
        "enable_airport_scheduler=true",
        "schedule_enabled=false",
        "ecom-737334244495-dev-lake",
        "ecom-737334244495-dev-airports-daily-pipeline",
        "ecom-737334244495-dev-airports-generate-day",
        "NOW+1DAY",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'apply-dev-airports-scheduler' && github.ref != 'refs/heads/main'",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'apply-dev-airports-scheduler' && github.ref == 'refs/heads/main'",
    ):
        if required not in apply:
            errors.append(f"dev-airports-scheduler workflow is missing {required}")
    if apply.count("terraform -chdir=infra apply") != 1:
        errors.append("dev-airports-scheduler workflow must contain exactly one terraform apply")
    if "terraform -chdir=infra apply" in run or "terraform apply" in run:
        errors.append("dev-airports-scheduler-run workflow must not terraform apply")
    if run.count("aws stepfunctions start-execution") != 1:
        errors.append("dev-airports-scheduler-run workflow must contain exactly one start-execution")
    for required in (
        "name: Dev airports scheduler run",
        "start-dev-airports-daily",
        "ecom-737334244495-dev-airports-daily-pipeline",
        "operating_date",
        "SUCCEEDED",
        "pull_request:",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'start-dev-airports-daily' && github.ref != 'refs/heads/main'",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'start-dev-airports-daily' && github.ref == 'refs/heads/main'",
    ):
        if required not in run:
            errors.append(f"dev-airports-scheduler-run workflow is missing {required}")
    for required in (
        "pythonshell",
        '"3.9"',
        "max_capacity = 1",
        "cron(0 0 * * ? *)",
        'var.schedule_enabled ? "ENABLED" : "DISABLED"',
        "GENERATE_JOB_NAME",
        "GOLD_JOB_NAME",
        "raw/airports/passenger_events/dt=*",
        "raw/airports/flight_events/dt=*",
        "raw/airports/fuel_records/dt=*",
        "raw/airports/weather_reports/dt=*",
    ):
        if required not in module and required not in asl:
            errors.append(f"airports-scheduler module is missing {required}")
    if "States.ArrayGetItem(States.StringSplit($$.Execution.StartTime, 'T'), 0)" not in asl:
        errors.append("state machine must resolve an omitted date from the execution start time")
    if asl.count("arn:aws:states:::glue:startJobRun.sync") != 2:
        errors.append("state machine must start exactly two Glue jobs with .sync")
    if '"--start_date.$": "$.operating_date"' not in asl or '"--operating_date.$": "$.operating_date"' not in asl:
        errors.append("both Glue jobs must receive the resolved operating_date")
    if '"--days": "1"' not in asl or '"--skew_mode": "aqe"' not in asl:
        errors.append("gold state must pass days 1 and skew_mode aqe")
    if '"NumberOfWorkers": 5' not in asl or '"WorkerType": "G.1X"' not in asl:
        errors.append("gold state must request 5 G.1X workers")
    if 'resource "aws_glue_crawler"' in module or "aws_iam_openid_connect_provider" in module:
        errors.append("airports-scheduler module must not declare a crawler or an OIDC provider")
    if module.count('resource "aws_iam_role"') != 3:
        errors.append("airports-scheduler module must declare exactly three IAM roles")
    if module.count('resource "aws_glue_job"') != 1:
        errors.append("airports-scheduler module must declare exactly one Glue job")
    if module.count('resource "aws_sfn_state_machine"') != 1:
        errors.append("airports-scheduler module must declare exactly one state machine")
    if module.count('resource "aws_scheduler_schedule"') != 1:
        errors.append("airports-scheduler module must declare exactly one schedule")
    if "schedule-group/default" not in module or "local.schedule_group_arn" not in module:
        errors.append("scheduler trust must use the default schedule-group ARN")
    if "schedule/default/" in module:
        errors.append("scheduler trust must not use a per-schedule ARN")
    if 'identifiers = ["scheduler.amazonaws.com"]' not in module:
        errors.append("scheduler trust must name scheduler.amazonaws.com")
    if 'actions   = ["states:StartExecution"]' not in module:
        errors.append("scheduler role must allow only states:StartExecution")
    writing = _statement_block(module, "WriteOneDay")
    if "s3:PutObject" not in writing or "s3:DeleteObject" not in writing:
        errors.append("WriteOneDay must put and delete")
    if "s3:*" in writing or "gold/" in writing or "raw/order-events" in writing or "reference/" in writing:
        errors.append("WriteOneDay must stay on the four raw day prefixes")
    listing = _statement_block(module, "ListOneDay")
    if "s3:ListBucket" not in listing or "s3:prefix" not in listing:
        errors.append("ListOneDay must be a prefix-scoped ListBucket")
    if "s3:PutObject" in listing or "s3:DeleteObject" in listing:
        errors.append("ListOneDay must not write")
    return errors


def check_glue_workflows() -> list[str]:
    errors = []
    apply_path = ROOT / ".github/workflows/dev-glue-job.yml"
    run_path = ROOT / ".github/workflows/dev-glue-job-run.yml"
    if not apply_path.is_file() or not run_path.is_file():
        return errors
    apply = apply_path.read_text(encoding="utf-8")
    run = run_path.read_text(encoding="utf-8")
    for label, text in (("dev-glue-job", apply), ("dev-glue-job-run", run)):
        for banned in ("id-token:", "role-to-assume", "\npush:"):
            if banned in text:
                errors.append(f"{label} workflow contains {banned.strip()!r}")
        for required in (
            "workflow_dispatch:",
            "force-skip-oidc",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "eu-north-1",
            "737334244495",
            "refs/heads/main",
        ):
            if required not in text:
                errors.append(f"{label} workflow is missing {required}")
    for required in (
        "pull_request:",
        "apply-dev-glue-job",
        "check_dev_plan.py",
        "--require-lake-noop",
        "--require-analytics",
        "--require-glue-job",
        "ecom-737334244495-dev-lake",
        "ecom-737334244495-dev-gold-orders",
    ):
        if required not in apply:
            errors.append(f"dev-glue-job workflow is missing {required}")
    if apply.count("terraform -chdir=infra apply") != 1:
        errors.append("dev-glue-job workflow must contain exactly one terraform apply")
    if "terraform -chdir=infra apply" in run or "terraform apply" in run:
        errors.append("dev-glue-job-run workflow must not terraform apply")
    if run.count("aws glue start-job-run") != 1:
        errors.append("dev-glue-job-run workflow must contain exactly one start-job-run")
    for required in ("start-dev-gold-orders", "ecom-737334244495-dev-gold-orders", "pull_request:"):
        if required not in run:
            errors.append(f"dev-glue-job-run workflow is missing {required}")
    module = (ROOT / "infra/modules/glue-jobs/main.tf").read_text(encoding="utf-8")
    for required in ('"5.0"', '"G.1X"', "${var.name}-gold-orders"):
        if required not in module:
            errors.append(f"glue-jobs module is missing {required}")
    if re.search(r"number_of_workers\s+=\s+2\b", module) is None:
        errors.append("glue-jobs module must keep 2 workers")
    if re.search(r"max_retries\s+=\s+0\b", module) is None:
        errors.append("glue-jobs module must keep max_retries at 0")
    if module.count('resource "aws_iam_role"') != 1:
        errors.append("glue-jobs module must declare exactly one IAM role")
    if 'resource "aws_glue_crawler"' in module or module.count('resource "aws_glue_job"') != 1:
        errors.append("glue-jobs module must declare exactly one Glue job and no crawler")
    errors.extend(glue_role_policy_errors(module))
    return errors


def self_test_guards() -> list[str]:
    errors = []
    tfvars_path = ROOT / "infra/envs/dev/terraform.tfvars"
    backend_path = ROOT / "infra/envs/dev/backend.hcl"
    if tfvars_path.is_file() and backend_path.is_file():
        good_tf = tfvars_path.read_text(encoding="utf-8")
        good_be = backend_path.read_text(encoding="utf-8")
        if scope_errors(good_tf, good_be):
            errors.append("committed dev files failed the scope self-test")
        relational = good_tf.replace("enable_relational       = false", "enable_relational       = true", 1)
        if relational == good_tf or not any("enable_relational" in item for item in scope_errors(relational, good_be)):
            errors.append("scope self-test did not reject enable_relational=true")
        analytics_off = good_tf.replace("enable_analytics        = true", "enable_analytics        = false", 1)
        if analytics_off == good_tf or not any(
            "enable_analytics" in item for item in scope_errors(analytics_off, good_be)
        ):
            errors.append("scope self-test did not reject enable_analytics=false")
        glue_off = good_tf.replace("enable_glue_jobs        = true", "enable_glue_jobs        = false", 1)
        if glue_off == good_tf or not any("enable_glue_jobs" in item for item in scope_errors(glue_off, good_be)):
            errors.append("scope self-test did not reject enable_glue_jobs=false")
        cutoff = good_tf.replace("10485760", "999", 1)
        if cutoff == good_tf or not any(
            "athena_bytes_scanned_cutoff_per_query" in item for item in scope_errors(cutoff, good_be)
        ):
            errors.append("scope self-test did not reject a bytes scanned cutoff below the provider minimum")
        east = good_tf.replace("eu-north-1", "us-east-1")
        if not scope_errors(east, good_be):
            errors.append("scope self-test did not reject us-east-1")
        if not any("DynamoDB" in item for item in scope_errors(good_tf, good_be + '\ndynamodb_table = "locks"\n')):
            errors.append("scope self-test did not reject a DynamoDB lock table")

    script = ROOT / "scripts/dev_state_bucket.sh"
    if script.is_file():
        parsed = subprocess.run(
            ["bash", str(script), "parse"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        if parsed.returncode != 0 or parsed.stdout.strip() != "ecom-737334244495-dev-tfstate eu-north-1":
            errors.append(
                "state bucket parse failed: "
                f"exit {parsed.returncode} stdout={parsed.stdout!r} stderr={parsed.stderr!r}"
            )
        bad = subprocess.run(
            ["bash", str(script), "parse"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
            env={"DEV_BACKEND_HCL": str(_write_bad_backend()), "PATH": "/usr/bin:/bin"},
        )
        if bad.returncode == 0:
            errors.append("state bucket parse accepted a non-dev backend file")

    plan_check = subprocess.run(
        [sys.executable, str(ROOT / "scripts/check_dev_plan.py"), "--self-test"],
        capture_output=True,
        text=True,
        check=False,
    )
    map_plan_check = subprocess.run(
        [sys.executable, str(ROOT / "scripts/check_airports_map_plan.py"), "--self-test"],
        capture_output=True,
        text=True,
        check=False,
    )
    if map_plan_check.returncode != 0:
        errors.append(
            map_plan_check.stdout.strip()
            or map_plan_check.stderr.strip()
            or "airports map plan self-test failed"
        )
    if plan_check.returncode != 0:
        errors.append(plan_check.stdout.strip() or plan_check.stderr.strip() or "dev plan self-test failed")

    catalog_check = subprocess.run(
        [sys.executable, str(ROOT / "scripts/check_catalog_contract.py"), "--self-test"],
        capture_output=True,
        text=True,
        check=False,
    )
    if catalog_check.returncode != 0:
        errors.append(
            catalog_check.stdout.strip()
            or catalog_check.stderr.strip()
            or "catalog contract self-test failed"
        )

    landing_check = subprocess.run(
        [sys.executable, str(ROOT / "scripts/land_dev_raw.py"), "self-test"],
        capture_output=True,
        text=True,
        check=False,
    )
    if landing_check.returncode != 0:
        errors.append(
            landing_check.stdout.strip()
            or landing_check.stderr.strip()
            or "raw landing self-test failed"
        )

    airport_landing = subprocess.run(
        [sys.executable, str(ROOT / "scripts/land_dev_airports.py"), "self-test"],
        capture_output=True,
        text=True,
        check=False,
    )
    if airport_landing.returncode != 0:
        errors.append(
            airport_landing.stdout.strip()
            or airport_landing.stderr.strip()
            or "airport landing self-test failed"
        )
    return errors


def _write_bad_backend() -> Path:
    path = ROOT / ".build" / "bad-backend.hcl"
    path.parent.mkdir(exist_ok=True)
    path.write_text('bucket = "other-bucket"\nregion = "us-east-1"\n', encoding="utf-8")
    return path


def check_secrets() -> list[str]:
    errors = []
    for path in _iter_files():
        if path.suffix not in TEXT_SUFFIXES and not path.name.endswith(".tfvars.example"):
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for pattern in SECRETS:
            if pattern.search(text):
                errors.append(f"possible secret in {_rel(path)} ({pattern.pattern})")
    return errors


def _airports_map_check() -> list[str]:
    checked = subprocess.run(
        [sys.executable, str(ROOT / "scripts/check_airports_map.py")],
        capture_output=True,
        text=True,
        check=False,
    )
    if checked.returncode == 0:
        return []
    text = checked.stdout.strip() or checked.stderr.strip() or "airports map check failed"
    return [text]


def main() -> int:
    errors = (
        check_required()
        + check_json()
        + check_links()
        + check_secrets()
        + check_dev_lake_scope()
        + check_dev_workflow()
        + check_land_workflow()
        + check_airport_land_workflow()
        + check_glue_workflows()
        + check_airport_glue_workflows()
        + check_airport_scheduler_workflows()
        + check_airport_workflow()
        + self_test_guards()
        + _airports_map_check()
    )
    if errors:
        print("Repository check failed:")
        for error in errors:
            print(f"  {error}")
        return 1
    print("Repository check ok (paths, JSON, links, secrets, dev lake, analytics, raw landing, glue job).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
