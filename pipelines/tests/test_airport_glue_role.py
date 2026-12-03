"""The airport Glue role lists parent prefixes and cannot write outside its folders."""

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("check_repo", ROOT / "scripts" / "check_repo.py")
check_repo = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_repo)


def test_committed_airport_policy_lists_the_parent_prefixes():
    assert check_repo.airport_glue_role_policy_errors() == []
    module = (ROOT / "infra/modules/glue-airports/main.tf").read_text(encoding="utf-8")
    for prefix in ('"raw"', '"raw/"', '"raw/airports"', '"raw/airports/"', '"gold"', '"gold/"', '"glue-temp"', '"glue-temp/"'):
        assert prefix in module


def test_a_write_outside_gold_airports_is_rejected():
    module = (ROOT / "infra/modules/glue-airports/main.tf").read_text(encoding="utf-8")
    widened = module.replace(
        '"${local.bucket_arn}/${local.gold_prefix}/*"',
        '"${local.bucket_arn}/gold/*"',
        1,
    )
    errors = check_repo.airport_glue_role_policy_errors(widened)
    assert any("WriteAirportsGold" in item for item in errors)

    raw_write = module.replace(
        '"${local.bucket_arn}/${local.gold_prefix}/*"',
        '"${local.bucket_arn}/raw/airports/*"',
        1,
    )
    errors = check_repo.airport_glue_role_policy_errors(raw_write)
    assert any("raw/airports" in item for item in errors)


def test_dropping_a_parent_prefix_is_rejected():
    module = (ROOT / "infra/modules/glue-airports/main.tf").read_text(encoding="utf-8")
    dropped = module.replace('        "raw/",\n', "", 1)
    errors = check_repo.airport_glue_role_policy_errors(dropped)
    assert any("ListBucket prefixes drifted" in item for item in errors)
