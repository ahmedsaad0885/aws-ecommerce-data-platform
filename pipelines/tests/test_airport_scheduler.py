"""Daily scheduler: date resolution, prefix safety, rolling days, and the state machine."""

import importlib.util
import json
import os
import re
import subprocess
import sys
import zipfile
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest

from pipelines.datasets.airports import (
    airport_params,
    day_index_for_date,
    write_partitioned_airports,
)

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "glue_airports_generate_day",
    ROOT / "pipelines" / "glue_airports_generate_day.py",
)
day = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(day)

ASL_PATH = ROOT / "infra" / "modules" / "airports-scheduler" / "daily.asl.json"


def _files(root: Path) -> dict[str, bytes]:
    found = {}
    for path in sorted(root.rglob("*")):
        if path.is_file():
            found[str(path.relative_to(root)).replace("\\", "/")] = path.read_bytes()
    return found


def _params():
    return replace(
        airport_params("mega", 42),
        days=3,
        flights_per_day=8,
        pax_per_flight=2,
    )


class _FakeS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.calls: list[tuple] = []

    def get_paginator(self, name: str):
        assert name == "list_objects_v2"
        return self

    def paginate(self, **kwargs):
        self.calls.append(("list", kwargs))
        prefix = kwargs["Prefix"]
        assert kwargs["Bucket"] == day.BUCKET
        assert kwargs["ExpectedBucketOwner"] == day.ACCOUNT
        contents = [{"Key": key} for key in sorted(self.objects) if key.startswith(prefix)]
        yield {"Contents": contents}

    def delete_objects(self, **kwargs):
        self.calls.append(("delete", kwargs))
        assert kwargs["Bucket"] == day.BUCKET
        assert kwargs["ExpectedBucketOwner"] == day.ACCOUNT
        for item in kwargs["Delete"]["Objects"]:
            self.objects.pop(item["Key"], None)

    def upload_file(self, filename, bucket, key, ExtraArgs):
        self.calls.append(("upload", bucket, key, ExtraArgs))
        assert bucket == day.BUCKET
        assert ExtraArgs["ServerSideEncryption"] == "AES256"
        assert ExtraArgs["ExpectedBucketOwner"] == day.ACCOUNT
        self.objects[key] = Path(filename).read_bytes()


def test_auto_is_yesterday_utc_and_a_named_date_is_kept():
    assert day.resolve_operating_date(None, today=date(2026, 12, 12)) == "2026-12-11"
    assert day.resolve_operating_date("auto", today=date(2026, 12, 12)) == "2026-12-11"
    assert day.resolve_operating_date("  ", today=date(2026, 4, 2)) == "2026-04-01"
    assert day.resolve_operating_date("2026-04-01") == "2026-04-01"
    assert day.resolve_operating_date("2026-06-01", today=date(2026, 4, 2)) == "2026-06-01"
    with pytest.raises(ValueError):
        day.resolve_operating_date("2026-03-31")
    with pytest.raises(ValueError):
        day.resolve_operating_date("04-01-2026")
    with pytest.raises(ValueError):
        day.resolve_operating_date("AUTO")
    assert day.parse_operating_date(["--JOB_NAME", "x", "--operating_date", "auto"]) == "auto"
    assert day.parse_operating_date(["--operating_date=2026-06-01"]) == "2026-06-01"
    assert day.parse_operating_date(["--JOB_ID", "1"]) is None


def test_only_one_day_prefix_for_the_four_streams_is_allowed():
    assert day.event_prefix("passenger_events", "2026-06-01") == (
        "raw/airports/passenger_events/dt=2026-06-01/"
    )
    assert day.check_event_prefix("raw/airports/fuel_records/dt=2026-04-02/") == "2026-04-02"
    assert day.object_key(
        "raw/airports/weather_reports/dt=2026-04-02/",
        "part-00000.ndjson",
    ) == "raw/airports/weather_reports/dt=2026-04-02/part-00000.ndjson"
    for bad in (
        "raw/",
        "raw/airports/",
        "raw/airports/passenger_events/",
        "raw/airports/passenger_events/dt=2026-03-31/",
        "raw/airports/reference/airports/",
        "raw/order-events/",
        "gold/airports/flight_facts/flight_date=2026-06-01/",
        "raw/airports/passenger_events/dt=2026-06-01",
        "raw/airports/passenger_events/dt=2026-06-01/extra/",
    ):
        with pytest.raises(ValueError):
            day.check_event_prefix(bad)
    with pytest.raises(ValueError):
        day.event_prefix("order_events", "2026-06-01")
    with pytest.raises(ValueError):
        day.object_key("raw/airports/passenger_events/dt=2026-06-01/", "../part-00000.ndjson")
    with pytest.raises(ValueError):
        day.object_key("raw/airports/passenger_events/dt=2026-06-01/", "part-00000.json")


def test_upload_replaces_only_that_day_and_sets_sse(tmp_path):
    operating = "2026-06-01"
    for stream in day.EVENT_STREAMS:
        folder = tmp_path / stream / f"dt={operating}"
        folder.mkdir(parents=True)
        (folder / "part-00000.ndjson").write_bytes(b'{"schema_version":1}\n')
    fake = _FakeS3()
    kept = "raw/airports/passenger_events/dt=2026-04-01/part-00000.ndjson"
    stale = f"raw/airports/passenger_events/dt={operating}/part-00003.ndjson"
    fake.objects[kept] = b"keep"
    fake.objects[stale] = b"stale"
    counts = day.upload_day(fake, tmp_path, operating)
    assert counts == {stream: 1 for stream in day.EVENT_STREAMS}
    assert fake.objects[kept] == b"keep"
    assert stale not in fake.objects
    uploaded = f"raw/airports/passenger_events/dt={operating}/part-00000.ndjson"
    assert fake.objects[uploaded] == b'{"schema_version":1}\n'
    uploads = [call for call in fake.calls if call[0] == "upload"]
    assert len(uploads) == 4
    assert {call[2].split("/")[2] for call in uploads} == set(day.EVENT_STREAMS)
    fake2 = _FakeS3()
    with pytest.raises(ValueError):
        day.delete_prefix(fake2, "raw/airports/")
    assert fake2.calls == []


def test_a_date_inside_the_horizon_matches_its_day_index_and_a_later_date_is_stable(tmp_path):
    params = _params()
    assert day_index_for_date(params, "2026-04-02") == 1
    inside = tmp_path / "inside"
    indexed = tmp_path / "indexed"
    write_partitioned_airports(
        params,
        inside,
        day_index=day_index_for_date(params, "2026-04-02"),
        skip_reference=True,
        part_bytes=8192,
    )
    write_partitioned_airports(params, indexed, day_index=1, skip_reference=True, part_bytes=8192)
    assert _files(inside) == _files(indexed)
    assert any("/dt=2026-04-02/" in name for name in _files(inside))

    first = tmp_path / "later-a"
    second = tmp_path / "later-b"
    later = day_index_for_date(params, "2026-04-04")
    assert later == 3
    assert later >= params.days
    write_partitioned_airports(params, first, day_index=later, skip_reference=True, part_bytes=8192)
    write_partitioned_airports(params, second, day_index=later, skip_reference=True, part_bytes=8192)
    assert _files(first) == _files(second)
    weather_parts = list((first / "weather_reports" / "dt=2026-04-04").glob("part-*.ndjson"))
    assert weather_parts
    weather = "".join(path.read_text(encoding="utf-8") for path in weather_parts)
    assert "2026-04-04T" in weather
    assert "2026-04-05T" not in weather
    with pytest.raises(ValueError):
        day_index_for_date(params, "2026-03-31")


def _library_members() -> list[str]:
    """The same files Terraform packs into the generator library zip."""
    module = (ROOT / "infra" / "modules" / "airports-scheduler" / "main.tf").read_text(encoding="utf-8")
    block = module.split('data "archive_file" "library"', 1)[1].split('data "aws_iam_policy_document"', 1)[0]
    names = re.findall(r'filename = "([^"]+)"', block)
    assert "pipelines/__init__.py" in names
    assert "pipelines/datasets/airports.py" in names
    return names


def _write_library_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w") as archive:
        for name in _library_members():
            archive.write(ROOT / name, name)


def test_packaged_library_imports_the_generator_in_a_clean_interpreter(tmp_path):
    library = tmp_path / "airports_generate_day_lib.zip"
    _write_library_zip(library)
    script = ROOT / "pipelines" / "glue_airports_generate_day.py"
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    missing = subprocess.run(
        [sys.executable, "-I", "-c", "import pipelines"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert missing.returncode != 0
    assert "pipelines" in missing.stderr
    loaded = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "\n".join(
                [
                    "import importlib.util, sys",
                    "sys.path.insert(0, sys.argv[1])",
                    "spec = importlib.util.spec_from_file_location('generator', sys.argv[2])",
                    "module = importlib.util.module_from_spec(spec)",
                    "spec.loader.exec_module(module)",
                    "assert module.resolve_operating_date('2026-04-01') == '2026-04-01'",
                    "assert module.LIBRARY_KEY == 'glue-scripts/airports_generate_day_lib.zip'",
                ]
            ),
            str(library),
            str(script),
        ],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert loaded.returncode == 0, loaded.stderr


def test_state_machine_sends_one_resolved_date_to_both_jobs():
    text = ASL_PATH.read_text(encoding="utf-8")
    asl = json.loads(text)
    assert asl["StartAt"] == "ResolveOperatingDate"
    states = asl["States"]
    choice = states["ResolveOperatingDate"]
    assert choice["Default"] == "UseExecutionDate"
    assert choice["Choices"][0]["Next"] == "UseInputDate"
    execution_date = states["UseExecutionDate"]["Parameters"]["operating_date.$"]
    assert execution_date == "States.ArrayGetItem(States.StringSplit($$.Execution.StartTime, 'T'), 0)"
    assert states["UseInputDate"]["Parameters"]["operating_date.$"] == "$.operating_date"
    assert states["UseInputDate"]["Next"] == "GenerateRawDay"
    assert states["UseExecutionDate"]["Next"] == "GenerateRawDay"
    generate = states["GenerateRawDay"]
    gold = states["BuildGoldDay"]
    assert generate["Resource"] == "arn:aws:states:::glue:startJobRun.sync"
    assert gold["Resource"] == "arn:aws:states:::glue:startJobRun.sync"
    assert generate["Parameters"]["JobName"] == "GENERATE_JOB_NAME"
    assert gold["Parameters"]["JobName"] == "GOLD_JOB_NAME"
    assert generate["Parameters"]["Arguments"]["--operating_date.$"] == "$.operating_date"
    assert gold["Parameters"]["Arguments"]["--start_date.$"] == "$.operating_date"
    assert gold["Parameters"]["Arguments"]["--days"] == "1"
    assert gold["Parameters"]["Arguments"]["--skew_mode"] == "aqe"
    assert gold["Parameters"]["WorkerType"] == "G.1X"
    assert gold["Parameters"]["NumberOfWorkers"] == 5
    assert generate["ResultPath"] == "$.generate"
    assert gold["ResultPath"] == "$.gold"
    assert generate["Next"] == "BuildGoldDay"
    assert gold["End"] is True
    for state in (generate, gold):
        retry = state["Retry"][0]
        assert "Glue.InternalServiceException" in retry["ErrorEquals"]
        assert "Glue.ConcurrentRunsExceededException" in retry["ErrorEquals"]
        assert retry["MaxAttempts"] == 3
        assert "States.ALL" not in retry["ErrorEquals"]
    rendered = text.replace("GENERATE_JOB_NAME", "ecom-737334244495-dev-airports-generate-day")
    rendered = rendered.replace("GOLD_JOB_NAME", "ecom-737334244495-dev-airports-mega-gold")
    parsed = json.loads(rendered)
    assert parsed["States"]["GenerateRawDay"]["Parameters"]["JobName"] == (
        "ecom-737334244495-dev-airports-generate-day"
    )
    assert parsed["States"]["BuildGoldDay"]["Parameters"]["JobName"] == (
        "ecom-737334244495-dev-airports-mega-gold"
    )
    assert parsed["States"]["BuildGoldDay"]["Parameters"]["Arguments"]["--start_date.$"] == "$.operating_date"
    module = (ROOT / "infra" / "modules" / "airports-scheduler" / "main.tf").read_text(encoding="utf-8")
    assert 'schedule_expression          = "cron(0 0 * * ? *)"' in module
    assert "schedule_enabled" in module
    assert 'var.schedule_enabled ? "ENABLED" : "DISABLED"' in module
    assert "cron(0 2 * * ? *)" not in module
    trust_start = module.index('data "aws_iam_policy_document" "scheduler_trust"')
    trust = module[trust_start : module.index('data "aws_iam_policy_document" "scheduler"', trust_start)]
    assert "scheduler.amazonaws.com" in trust
    assert 'variable = "aws:SourceAccount"' in trust
    assert "local.account_id" in trust
    assert "local.schedule_group_arn" in trust
    assert "schedule-group/default" in module
    assert "schedule/default/" not in trust
    assert "schedule/default/" not in module
    policy_start = module.index('data "aws_iam_policy_document" "scheduler"')
    policy = module[policy_start : module.index('resource "aws_iam_role" "scheduler"', policy_start)]
    assert 'actions   = ["states:StartExecution"]' in policy
    assert "local.state_machine_arn" in policy
    assert "states:*" not in policy
