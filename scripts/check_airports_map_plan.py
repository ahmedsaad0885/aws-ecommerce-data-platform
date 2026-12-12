#!/usr/bin/env python3
"""Fail a Terraform JSON plan that is not the airports map stack.

The map stack has its own state key. This guard allows the private bucket,
CloudFront, one Glue job, and that job's role. It rejects deletes, a second
identity, a crawler, and anything outside module.airports_map.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

PREFIX = "module.airports_map."
SAFE_ACTIONS = {"no-op", "create", "update", "read"}
ALLOWED_TYPES = {
    "aws_s3_bucket",
    "aws_s3_bucket_versioning",
    "aws_s3_bucket_server_side_encryption_configuration",
    "aws_s3_bucket_ownership_controls",
    "aws_s3_bucket_public_access_block",
    "aws_s3_bucket_lifecycle_configuration",
    "aws_s3_bucket_policy",
    "aws_s3_object",
    "aws_cloudfront_origin_access_control",
    "aws_cloudfront_distribution",
    "aws_cloudfront_cache_policy",
    "aws_iam_role",
    "aws_iam_role_policy",
    "aws_glue_job",
    "aws_iam_policy_document",
    "aws_caller_identity",
}
REQUIRED_SUFFIXES = (
    "aws_s3_bucket.map",
    "aws_s3_bucket_public_access_block.map",
    "aws_s3_bucket_policy.map",
    "aws_cloudfront_origin_access_control.map",
    "aws_cloudfront_distribution.map",
    "aws_cloudfront_cache_policy.data",
    "aws_iam_role.job",
    "aws_iam_role_policy.job",
    "aws_glue_job.export",
    "aws_s3_object.script",
)
SINGLETONS = {
    "aws_s3_bucket": 1,
    "aws_cloudfront_distribution": 1,
    "aws_iam_role": 1,
    "aws_glue_job": 1,
    "aws_cloudfront_origin_access_control": 1,
}
PUBLIC_FLAGS = (
    "block_public_acls",
    "block_public_policy",
    "ignore_public_acls",
    "restrict_public_buckets",
)


def violations(plan: dict, *, expect_bucket: str | None = None, raw: str = "") -> list[str]:
    changes = plan.get("resource_changes")
    if not isinstance(changes, list):
        return ["resource_changes is not a list"]
    found: list[str] = []
    counts: dict[str, int] = {}
    addresses: list[str] = []
    for change in changes:
        if not isinstance(change, dict):
            found.append("resource change is not an object")
            continue
        address = str(change.get("address", ""))
        addresses.append(address)
        mode = change.get("mode")
        resource_type = str(change.get("type", ""))
        actions = (change.get("change") or {}).get("actions")
        if not isinstance(actions, list) or not actions:
            found.append(f"{address or '<missing address>'} has no actions")
            actions = []
        if any(action not in SAFE_ACTIONS for action in actions):
            found.append(f"{address} actions {actions}")
        if "delete" in actions:
            found.append(f"{address} deletes a resource")
        if not address.startswith(PREFIX):
            found.append(f"{address} is outside the airports map module")
            continue
        if resource_type not in ALLOWED_TYPES:
            found.append(f"{address} ({mode} {resource_type})")
            continue
        if mode == "managed":
            counts[resource_type] = counts.get(resource_type, 0) + 1
        after = (change.get("change") or {}).get("after")
        if isinstance(after, dict):
            found.extend(_after_violations(address, resource_type, after))
    for resource_type, expected in SINGLETONS.items():
        actual = counts.get(resource_type, 0)
        if actual != expected:
            found.append(f"expected {expected} {resource_type}, found {actual}")
    for suffix in REQUIRED_SUFFIXES:
        needle = PREFIX + suffix
        if needle not in addresses:
            found.append(f"plan is missing {needle}")
    if expect_bucket and expect_bucket not in raw:
        found.append(f"plan does not mention bucket {expect_bucket}")
    if "ecom-737334244495-dev-airports-map-export" not in raw:
        found.append("plan does not mention the map export job")
    return found


def _after_violations(address: str, resource_type: str, after: dict) -> list[str]:
    found = []
    if resource_type == "aws_s3_bucket_public_access_block":
        for flag in PUBLIC_FLAGS:
            if flag in after and after.get(flag) is not True:
                found.append(f"{address} {flag} must stay true")
    if resource_type == "aws_cloudfront_distribution":
        price = after.get("price_class")
        if price not in (None, "PriceClass_100"):
            found.append(f"{address} price_class {price}")
    if resource_type == "aws_glue_job":
        if after.get("glue_version") not in (None, "5.0"):
            found.append(f"{address} glue_version {after.get('glue_version')}")
        if after.get("worker_type") not in (None, "G.1X"):
            found.append(f"{address} worker_type {after.get('worker_type')}")
        workers = after.get("number_of_workers")
        if workers not in (None, 2, "2"):
            found.append(f"{address} number_of_workers {workers}")
    if resource_type == "aws_s3_bucket_website_configuration":
        found.append(f"{address} must not be a public website")
    return found


def _change(suffix: str, resource_type: str, actions: list[str] | None = None, after: dict | None = None) -> dict:
    change: dict = {"actions": actions or ["create"]}
    if after is not None:
        change["after"] = after
    return {
        "address": PREFIX + suffix,
        "mode": "managed" if resource_type not in {"aws_iam_policy_document", "aws_caller_identity"} else "data",
        "type": resource_type,
        "change": change,
    }


def _allowed_plan() -> dict:
    bucket = "ecom-737334244495-dev-airports-map"
    return {
        "resource_changes": [
            _change("aws_s3_bucket.map", "aws_s3_bucket", after={"bucket": bucket}),
            _change("aws_s3_bucket_versioning.map", "aws_s3_bucket_versioning"),
            _change(
                "aws_s3_bucket_server_side_encryption_configuration.map",
                "aws_s3_bucket_server_side_encryption_configuration",
            ),
            _change("aws_s3_bucket_ownership_controls.map", "aws_s3_bucket_ownership_controls"),
            _change(
                "aws_s3_bucket_public_access_block.map",
                "aws_s3_bucket_public_access_block",
                after={flag: True for flag in PUBLIC_FLAGS},
            ),
            _change("aws_s3_bucket_lifecycle_configuration.map", "aws_s3_bucket_lifecycle_configuration"),
            _change("aws_s3_bucket_policy.map", "aws_s3_bucket_policy"),
            _change("aws_s3_object.script", "aws_s3_object"),
            _change("aws_cloudfront_origin_access_control.map", "aws_cloudfront_origin_access_control"),
            _change(
                "aws_cloudfront_distribution.map",
                "aws_cloudfront_distribution",
                after={"price_class": "PriceClass_100", "comment": bucket},
            ),
            _change("aws_cloudfront_cache_policy.data", "aws_cloudfront_cache_policy"),
            _change("aws_iam_role.job", "aws_iam_role"),
            _change("aws_iam_role_policy.job", "aws_iam_role_policy"),
            _change(
                "aws_glue_job.export",
                "aws_glue_job",
                after={"glue_version": "5.0", "worker_type": "G.1X", "number_of_workers": 2, "name": f"{bucket.rsplit('-airports-map', 1)[0]}-airports-map-export"},
            ),
            _change("data.aws_caller_identity.current", "aws_caller_identity", ["read"]),
            _change("data.aws_iam_policy_document.job", "aws_iam_policy_document", ["read"]),
            _change("data.aws_iam_policy_document.trust", "aws_iam_policy_document", ["read"]),
            _change("data.aws_iam_policy_document.bucket", "aws_iam_policy_document", ["read"]),
        ]
    }


def self_test() -> list[str]:
    errors = []
    bucket = "ecom-737334244495-dev-airports-map"
    allowed = _allowed_plan()
    raw = json.dumps(allowed) + "ecom-737334244495-dev-airports-map-export"
    flagged = violations(allowed, expect_bucket=bucket, raw=raw)
    if flagged:
        errors.append(f"map plan was rejected: {flagged}")
    public = {
        "resource_changes": [
            _change(
                "aws_s3_bucket_public_access_block.map",
                "aws_s3_bucket_public_access_block",
                after={"block_public_acls": False},
            )
        ]
    }
    if not any("block_public_acls" in item for item in violations(public, raw=raw)):
        errors.append("a public ACL was allowed")
    widened = {
        "resource_changes": list(allowed["resource_changes"])
        + [_change("aws_iam_role.other", "aws_iam_role")]
    }
    if not violations(widened, expect_bucket=bucket, raw=raw):
        errors.append("a second role was allowed")
    outside = {
        "resource_changes": [
            _change("aws_s3_bucket.map", "aws_s3_bucket")
        ]
    }
    outside["resource_changes"].append(
        {
            "address": "module.data_lake[0].aws_s3_bucket.lake",
            "mode": "managed",
            "type": "aws_s3_bucket",
            "change": {"actions": ["update"]},
        }
    )
    if not any("outside" in item for item in violations(outside, raw=raw)):
        errors.append("a lake bucket change was allowed")
    deleted = {
        "resource_changes": [_change("aws_s3_bucket.map", "aws_s3_bucket", ["delete"])]
    }
    if not any("delete" in item for item in violations(deleted, raw=raw)):
        errors.append("a delete was allowed")
    if not any("aws_glue_job.export" in item for item in violations({"resource_changes": []}, raw=bucket)):
        errors.append("an empty plan did not notice the missing job")
    return errors


def main(argv: list[str]) -> int:
    if "--self-test" in argv:
        errors = self_test()
        if errors:
            print("Airports map plan self-test failed:")
            for error in errors:
                print(f"  {error}")
            return 1
        print("Airports map plan self-test ok.")
        return 0

    expect = None
    args: list[str] = []
    index = 0
    while index < len(argv):
        if argv[index] == "--expect-bucket":
            index += 1
            if index >= len(argv):
                print("Missing value for --expect-bucket", file=sys.stderr)
                return 2
            expect = argv[index]
        else:
            args.append(argv[index])
        index += 1
    if len(args) != 1:
        print(
            "usage: check_airports_map_plan.py PLAN.json [--expect-bucket NAME] | --self-test",
            file=sys.stderr,
        )
        return 2
    path = Path(args[0])
    raw = path.read_text(encoding="utf-8")
    plan = json.loads(raw)
    if not isinstance(plan, dict):
        print("Plan JSON must be an object", file=sys.stderr)
        return 1
    found = violations(plan, expect_bucket=expect, raw=raw)
    if found:
        print("Plan is outside the airports map guard:")
        for item in found:
            print(f"  {item}")
        return 1
    print("Plan matches the airports map guard.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
