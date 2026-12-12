#!/usr/bin/env python3
"""Static checks for the flight map. No AWS credentials and no Terraform plan."""

from __future__ import annotations

import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

LAKE_LIST_PREFIXES = (
    '"raw"',
    '"raw/"',
    '"raw/airports"',
    '"raw/airports/"',
    '"raw/airports/reference"',
    '"raw/airports/reference/"',
    '"raw/airports/reference/airports"',
    '"raw/airports/reference/airports/*"',
    '"gold"',
    '"gold/"',
    '"gold/airports"',
    '"gold/airports/"',
    '"gold/airports/flight_facts"',
    '"gold/airports/flight_facts/"',
    '"gold/airports/flight_facts/*"',
    '"gold/airports/od_matrix"',
    '"gold/airports/od_matrix/"',
    '"gold/airports/od_matrix/*"',
    '"gold/airports/airport_daily_ops"',
    '"gold/airports/airport_daily_ops/"',
    '"gold/airports/airport_daily_ops/*"',
)
MAP_LIST_PREFIXES = (
    '"data"',
    '"data/"',
    '"data/*"',
    '"data/days"',
    '"data/days/"',
    '"data/days/*"',
    '"glue-scripts"',
    '"glue-scripts/"',
    '"glue-scripts/*"',
    '"glue-temp"',
    '"glue-temp/"',
    '"glue-temp/*"',
)


def _read(path: str) -> str:
    file = ROOT / path
    if not file.is_file():
        return ""
    return file.read_text(encoding="utf-8")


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


def module_errors(module: str | None = None) -> list[str]:
    if module is None:
        module = _read("infra/modules/airports-map/main.tf")
    if not module:
        return ["airports-map module is missing"]
    errors = []
    patterns = {
        "glue 5.0": r'glue_version\s+=\s+"5\.0"',
        "G.1X workers": r'worker_type\s+=\s+"G\.1X"',
        "2 workers": r"number_of_workers\s+=\s+2\b",
        "export job name": r"\$\{var\.name\}-airports-map-export",
        "OAC origin type": r'origin_access_control_origin_type\s+=\s+"s3"',
        "OAC signing": r'signing_behavior\s+=\s+"always"',
        "data cache path": r'path_pattern\s+=\s+"/data/\*"',
        "60 second data TTL": r"default_ttl\s+=\s+60\b",
        "PriceClass_100": r'price_class\s+=\s+"PriceClass_100"',
        "block public acls": r"block_public_acls\s+=\s+true",
        "block public policy": r"block_public_policy\s+=\s+true",
        "ignore public acls": r"ignore_public_acls\s+=\s+true",
        "restrict public buckets": r"restrict_public_buckets\s+=\s+true",
        "CloudFront read statement": r"AllowCloudFrontRead",
        "SourceArn condition": r'variable\s+=\s+"AWS:SourceArn"',
        "CloudFront service principal": r"cloudfront\.amazonaws\.com",
        "TLS deny": r"DenyInsecureTransport",
        "read reference airports": r"\$\{local\.lake_bucket_arn\}/raw/airports/reference/airports/\*",
        "read gold airports": r"\$\{local\.lake_bucket_arn\}/gold/airports/\*",
        "write map data": r"\$\{aws_s3_bucket\.map\.arn\}/data/\*",
    }
    for label, pattern in patterns.items():
        if re.search(pattern, module) is None:
            errors.append(f"airports-map module is missing {label}")
    if module.count('resource "aws_iam_role"') != 1:
        errors.append("airports-map module must declare exactly one IAM role")
    if module.count('resource "aws_glue_job"') != 1:
        errors.append("airports-map module must declare exactly one Glue job")
    if module.count('resource "aws_cloudfront_distribution"') != 1:
        errors.append("airports-map module must declare exactly one distribution")
    if 'resource "aws_glue_crawler"' in module or 'resource "aws_glue_trigger"' in module:
        errors.append("airports-map module must not declare a crawler or a trigger")
    if "aws_s3_bucket_website_configuration" in module or "public-read" in module:
        errors.append("airports-map module must not publish the bucket as a website")
    listing = _statement_block(module, "ListLakePrefixes")
    if tuple(_list_values(listing)) != LAKE_LIST_PREFIXES:
        errors.append(f"ListLakePrefixes drifted: {_list_values(listing)}")
    map_listing = _statement_block(module, "ListMapPrefixes")
    if tuple(_list_values(map_listing)) != MAP_LIST_PREFIXES:
        errors.append(f"ListMapPrefixes drifted: {_list_values(map_listing)}")
    writing = _statement_block(module, "WriteMapData")
    if "s3:DeleteObject" in writing or "s3:*" in writing:
        errors.append("WriteMapData must not delete objects or use s3:*")
    if "s3:PutObject" not in writing:
        errors.append("WriteMapData must allow s3:PutObject")
    reading = _statement_block(module, "ReadLakeObjects")
    if "s3:PutObject" in reading or "s3:DeleteObject" in reading:
        errors.append("ReadLakeObjects must not write the lake")
    temp = _statement_block(module, "WriteMapTemp")
    if "data/*" in temp:
        errors.append("WriteMapTemp must not grant data/*")
    return errors


def stack_errors() -> list[str]:
    errors = []
    backend = _read("infra/airports-map/envs/dev/backend.hcl")
    tfvars = _read("infra/airports-map/envs/dev/terraform.tfvars")
    root = _read("infra/airports-map/main.tf")
    if not backend or not tfvars or not root:
        return ["airports map stack files are missing"]
    for required in (
        'bucket       = "ecom-737334244495-dev-tfstate"',
        'key          = "ecommerce-data-platform/dev/airports-map.tfstate"',
        'region       = "eu-north-1"',
        "use_lockfile = true",
        "encrypt      = true",
    ):
        if required not in backend:
            errors.append(f"map backend.hcl is missing {required}")
    if "ecommerce-data-platform/dev/terraform.tfstate" in backend:
        errors.append("map backend must not use the shared dev state key")
    if re.search(r"dynamodb_table", backend):
        errors.append("map backend.hcl must not set a DynamoDB lock table")
    if "us-east-1" in backend or "us-east-1" in tfvars:
        errors.append("map dev files must not use us-east-1")
    for required in (
        'aws_region       = "eu-north-1"',
        'name             = "ecom-737334244495-dev"',
        'lake_bucket_name = "ecom-737334244495-dev-lake"',
    ):
        if required not in tfvars:
            errors.append(f"map terraform.tfvars is missing {required}")
    if 'source = "../modules/airports-map"' not in root:
        errors.append("map root must call modules/airports-map")
    return errors


def workflow_errors() -> list[str]:
    errors = []
    apply = _read(".github/workflows/dev-airports-map.yml")
    export = _read(".github/workflows/dev-airports-map-export.yml")
    if not apply or not export:
        return ["airports map workflows are missing"]
    for label, text in (("dev-airports-map", apply), ("dev-airports-map-export", export)):
        for banned in ("id-token:", "role-to-assume", "\npush:", "--delete", "s3 rm", "terraform apply -auto-approve"):
            if banned in text:
                errors.append(f"{label} workflow contains {banned.strip()!r}")
        for required in (
            "workflow_dispatch:",
            "pull_request:",
            "force-skip-oidc",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "allowed-account-ids",
            "eu-north-1",
            "737334244495",
            "refs/heads/main",
        ):
            if required not in text:
                errors.append(f"{label} workflow is missing {required}")
    for required in (
        "name: Dev airports map",
        "apply-dev-airports-map",
        "check_airports_map_plan.py",
        "ecom-737334244495-dev-airports-map",
        "infra/airports-map",
        "apps/airports-map/",
        "aws s3 sync",
        "--exclude \"data/*\"",
        "create-invalidation",
        "if: github.event_name == 'pull_request' || (github.event_name == 'workflow_dispatch' && github.event.inputs.confirm != 'apply-dev-airports-map')",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'apply-dev-airports-map' && github.ref != 'refs/heads/main'",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'apply-dev-airports-map' && github.ref == 'refs/heads/main'",
    ):
        if required not in apply:
            errors.append(f"dev-airports-map workflow is missing {required}")
    if apply.count("terraform -chdir=infra/airports-map apply") != 1:
        errors.append("dev-airports-map workflow must contain exactly one terraform apply")
    if "terraform -chdir=infra apply" in apply:
        errors.append("dev-airports-map workflow must not apply the shared infra root")
    for required in (
        "name: Dev airports map export",
        "export-dev-airports-map",
        "ecom-737334244495-dev-airports-map-export",
        "aws glue start-job-run",
        "SUCCEEDED",
        "--paths \"/data/*\"",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'export-dev-airports-map' && github.ref != 'refs/heads/main'",
        "if: github.event_name == 'workflow_dispatch' && github.event.inputs.confirm == 'export-dev-airports-map' && github.ref == 'refs/heads/main'",
    ):
        if required not in export:
            errors.append(f"dev-airports-map-export workflow is missing {required}")
    if "terraform -chdir=infra/airports-map apply" in export or "terraform apply" in export:
        errors.append("dev-airports-map-export workflow must not terraform apply")
    if export.count("aws glue start-job-run") != 1:
        errors.append("dev-airports-map-export workflow must contain exactly one start-job-run")
    return errors


def app_errors() -> list[str]:
    html = _read("apps/airports-map/index.html")
    script = _read("apps/airports-map/app.js")
    css = _read("apps/airports-map/styles.css")
    if not html or not script or not css:
        return ["airports map app files are missing"]
    errors = []
    for required in (
        'href="styles.css"',
        'src="app.js"',
        "leaflet.min.js",
        "leaflet.min.css",
        "integrity=",
        "server.arcgisonline.com",
        "export-dev-airports-map",
        "does not invent flights",
        "Pipeline architecture",
        "Origin Access Control",
        "Parquet",
        "CloudFront",
        "ecom-737334244495-dev-airports-map-export",
        "Content-Security-Policy",
    ):
        if required not in html:
            errors.append(f"index.html is missing {required}")
    if re.search(r"<script(?![^>]*\bsrc=)[^>]*>", html):
        errors.append("index.html must not contain an inline script")
    for required in (
        "data/manifest.json",
        "data/days/",
        "data/airports.json",
        "requestAnimationFrame",
        "function slerp",
        "flight-canvas",
        "403",
        "404",
        'data-speed="1"',
        'data-speed="60"',
        "#2ee6d6",
        "#ffb020",
        "#ff4d6d",
        "#ff2d55",
        "#c49bff",
        "prefers-reduced-motion",
    ):
        # speeds live in the HTML; colors and animation live in JS and CSS.
        blob = script + "\n" + html + "\n" + css
        if required not in blob:
            errors.append(f"flight map app is missing {required}")
    if "prefers-reduced-motion" not in css:
        errors.append("styles.css must respect prefers-reduced-motion")
    if "#061018" not in css and "#071018" not in css:
        errors.append("styles.css is missing the dark map background")
    node = shutil.which("node")
    if node:
        checked = subprocess.run([node, "--check", str(ROOT / "apps/airports-map/app.js")], capture_output=True, text=True, check=False)
        if checked.returncode != 0:
            errors.append(checked.stderr.strip() or "app.js failed node --check")
    return errors


def all_errors() -> list[str]:
    return module_errors() + stack_errors() + workflow_errors() + app_errors()


def main() -> int:
    errors = all_errors()
    if errors:
        print("Airports map check failed:")
        for error in errors:
            print(f"  {error}")
        return 1
    print("Airports map check ok.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
