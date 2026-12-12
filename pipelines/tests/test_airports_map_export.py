"""Pure snapshot rules for the flight map. No Spark and no AWS."""

from datetime import datetime, timezone
from pathlib import Path

import pytest

from pipelines import airports_map_export as export

ROOT = Path(__file__).resolve().parents[2]


def fact(
    number,
    *,
    hour=12,
    minute=0,
    origin="ATL",
    dest="ORD",
    status="arrived",
    delay=0,
    cancelled=False,
    rerouted=False,
    diverted=False,
    actual_departure=None,
    flight_date="2026-04-01",
):
    arrival_hour = hour + 2
    arrival_date = flight_date
    if arrival_hour >= 24:
        arrival_hour -= 24
        year, month, day = (int(part) for part in flight_date.split("-"))
        arrival_date = f"{year:04d}-{month:02d}-{day + 1:02d}"
    return {
        "flight_id": number,
        "flight_number": number,
        "airline_iata": number[:2],
        "aircraft_type": "B738",
        "origin_iata": origin,
        "destination_iata": dest,
        "scheduled_departure_at": f"{flight_date}T{hour:02d}:{minute:02d}:00Z",
        "scheduled_arrival_at": f"{arrival_date}T{arrival_hour:02d}:{minute:02d}:00Z",
        "actual_departure_at": actual_departure,
        "actual_arrival_at": None,
        "delay_minutes": delay,
        "status": status,
        "cancelled": cancelled,
        "rerouted": rerouted,
        "diverted": diverted,
    }


def test_status_priority():
    assert export.status_code({"cancelled": True, "status": "arrived", "delay_minutes": 40}) == "X"
    assert export.status_code({"status": "cancelled", "delay_minutes": 0}) == "X"
    assert export.status_code({"diverted": True, "rerouted": True, "delay_minutes": 30}) == "V"
    assert export.status_code({"rerouted": True, "delay_minutes": 40, "status": "delayed"}) == "R"
    assert export.status_code({"status": "delayed", "delay_minutes": 0}) == "D"
    assert export.status_code({"status": "arrived", "delay_minutes": 15}) == "D"
    assert export.status_code({"status": "arrived", "delay_minutes": 14}) == "O"
    assert export.status_code({"status": "airborne", "delay_minutes": 0}) == "O"


def test_minutes_cross_midnight_and_actual_times_win():
    assert export.minutes_after_midnight("2026-04-01", "2026-04-01T00:00:00Z") == 0
    assert export.minutes_after_midnight("2026-04-01", "2026-04-01T12:30:00Z") == 750
    assert export.minutes_after_midnight("2026-04-01", "2026-04-02T01:10:00Z") == 1510
    assert export.minutes_after_midnight("2026-04-01", None) is None
    row = fact("DL1000", hour=12, actual_departure="2026-04-01T13:05:00Z")
    departure, arrival = export.flight_window(row, "2026-04-01")
    assert departure == 785
    assert arrival > departure


def test_sample_is_capped_stratified_and_keeps_rare_statuses():
    rows = []
    for hour in range(24):
        for index in range(80):
            origin = ["ATL", "ORD", "DEN", "LAX", "SEA"][index % 5]
            dest = "MCI" if origin != "MCI" else "STL"
            rows.append(fact(f"DL{hour:02d}{index:03d}", hour=hour, minute=index % 60, origin=origin, dest=dest))
    for index in range(40):
        rows.append(
            fact(
                f"XX{index:04d}",
                hour=index % 24,
                minute=10,
                origin="BOS",
                dest="MIA",
                status="cancelled",
                cancelled=True,
            )
        )
    picked = export.select_representative_flights(rows, "2026-04-01", 1500)
    assert len(picked) == 1500
    assert export.select_representative_flights(rows, "2026-04-01", 1500) == picked
    hours = {export.flight_window(row, "2026-04-01")[0] // 60 for row in picked}
    assert hours == set(range(24))
    cancelled = [row for row in picked if export.status_code(row) == "X"]
    assert len(cancelled) == 40


def test_a_day_of_only_cancellations_still_fills_the_cap():
    rows = [
        fact(f"ZZ{index:04d}", hour=index % 24, minute=5, status="cancelled", cancelled=True)
        for index in range(2000)
    ]
    picked = export.select_representative_flights(rows, "2026-04-01", 1500)
    assert len(picked) == 1500
    assert all(export.status_code(row) == "X" for row in picked)


def test_day_document_uses_full_counts_and_a_short_flight_list():
    facts = [fact(f"DL{index:04d}", hour=index % 24, minute=index % 50, delay=index % 7) for index in range(30)]
    facts.append(fact("DL9999", hour=8, status="cancelled", cancelled=True, delay=0))
    ops = [
        {
            "airport_iata": "ATL",
            "departures": 20,
            "arrivals": 11,
            "cancellations": 1,
            "avg_departure_delay_minutes": 4.5,
        },
        {
            "airport_iata": "ORD",
            "departures": 11,
            "arrivals": 20,
            "cancellations": 0,
            "avg_departure_delay_minutes": 3,
        },
    ]
    od = [
        {"origin_iata": "ATL", "destination_iata": "ORD", "flights": 20, "passengers": 400, "boarded": 360},
        {"origin_iata": "MCI", "destination_iata": "STL", "flights": 2, "passengers": 40, "boarded": 30},
    ]
    document = export.build_day_document("2026-04-01", facts, ops, od, flight_cap=10)
    assert document["kpis"]["flights"] == 31
    assert len(document["flights"]) == 10
    assert document["kpis"]["passengers"] == 440
    assert document["kpis"]["boarded"] == 390
    assert document["kpis"]["cancellations"] == 1
    assert document["kpis"]["busiest_hub"] == "ATL"
    assert document["flights"][0][7] in {"O", "D", "X", "V", "R"}
    assert len(document["flights"][0]) == len(export.FLIGHT_FIELDS)
    routes = {(row["origin"], row["dest"]) for row in document["routes"]}
    assert ("MCI", "STL") in routes
    assert export.encoded_size(document) < export.MAX_DAY_BYTES


def test_manifest_and_airports_roll_up_two_days():
    airports = [
        {"iata": "ATL", "name": "Hartsfield-Jackson Atlanta International", "city": "Atlanta", "latitude": "33.6407", "longitude": "-84.4277"},
        {"iata": "ORD", "name": "Chicago O'Hare International", "city": "Chicago", "latitude": "41.9742", "longitude": "-87.9073"},
        {"iata": "ZZZ", "name": "Missing", "city": "Nowhere", "latitude": "", "longitude": ""},
    ]
    day_one = [
        fact("DL1000", delay=10),
        fact("DL1001", delay=30, origin="ORD", dest="ATL"),
        fact("DL1002", status="cancelled", cancelled=True, origin="ATL", dest="DEN"),
    ]
    day_two = [fact("DL2000", delay=0, flight_date="2026-04-02")]
    documents = export.assemble_export(
        airports,
        {"2026-04-01": day_one, "2026-04-02": day_two, "2026-06-01": [fact("DL3000")]},
        {},
        {
            "2026-04-01": [{"origin_iata": "ATL", "destination_iata": "ORD", "flights": 2, "passengers": 50, "boarded": 40}],
            "2026-04-02": [{"origin_iata": "ATL", "destination_iata": "ORD", "flights": 1, "passengers": 10, "boarded": 10}],
        },
        exported_at_utc="2026-12-12T11:00:00Z",
        flight_cap=10,
    )
    manifest = documents["data/manifest.json"]
    assert manifest["flight_dates"] == ["2026-04-01", "2026-04-02"]
    assert manifest["summary"]["total_flights"] == 4
    assert manifest["summary"]["total_passengers"] == 60
    assert manifest["summary"]["total_boarded"] == 50
    assert manifest["summary"]["cancellation_rate"] == 0.25
    assert manifest["summary"]["airport_count"] == 2
    assert manifest["exported_at_utc"] == "2026-12-12T11:00:00Z"
    by_iata = {row["iata"]: row for row in documents["data/airports.json"]}
    assert set(by_iata) == {"ATL", "ORD"}
    assert by_iata["ATL"]["lat"] == 33.6407
    assert by_iata["ATL"]["lon"] == -84.4277
    assert by_iata["ATL"]["total_departures"] == 3
    assert by_iata["ORD"]["total_arrivals"] == 2
    assert "data/days/2026-06-01.json" not in documents


def test_full_sample_stays_inside_the_byte_budget():
    facts = []
    for index in range(4000):
        facts.append(
            fact(
                f"WN{index:05d}",
                hour=index % 24,
                minute=index % 60,
                origin=["ATL", "ORD", "DFW", "DEN", "LAX"][index % 5],
                dest=["SEA", "BOS", "MIA", "PHX", "SLC"][index % 5],
                delay=index % 90,
            )
        )
    document = export.build_day_document("2026-05-30", facts, [], [], flight_cap=1500)
    assert document["kpis"]["flights"] == 4000
    assert len(document["flights"]) == 1500
    size = export.encoded_size(export.shrink_day(document))
    assert 50_000 < size < export.MAX_DAY_BYTES
    assert len(export.shrink_day(document)["flights"]) == 1500


def test_horizon_and_keys_and_job_args():
    with pytest.raises(ValueError):
        export.build_day_document("2026-03-31", [], [], [])
    with pytest.raises(ValueError):
        export.build_day_document("2026-05-31", [], [], [])
    assert export.in_horizon("2026-04-01")
    assert export.in_horizon("2026-05-30")
    with pytest.raises(ValueError):
        export.object_key("data", "..", "secret")
    assert export.object_key("data", "days", "2026-04-01.json") == "data/days/2026-04-01.json"
    args = export.parse_job_args(
        ["--JOB_NAME", "x", "--lake_bucket", "ecom-737334244495-dev-lake", "--enable-metrics", "false"]
    )
    assert args["lake_bucket"] == "ecom-737334244495-dev-lake"
    assert args["map_bucket"] == export.MAP_BUCKET
    text = (ROOT / "pipelines" / "airports_map_export.py").read_text(encoding="utf-8")
    head = text.split("def run_job", 1)[0]
    assert "import pyspark" not in head
    assert "import boto3" not in head


def test_utc_stamp_has_no_microseconds():
    stamp = export.utc_now_text()
    parsed = datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    assert parsed.tzinfo == timezone.utc


def test_map_static_checks_and_a_widened_policy_fails():
    import importlib.util

    spec = importlib.util.spec_from_file_location("check_airports_map", ROOT / "scripts" / "check_airports_map.py")
    checker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(checker)
    assert checker.all_errors() == []
    module = (ROOT / "infra/modules/airports-map/main.tf").read_text(encoding="utf-8")
    widened = module.replace(
        '"s3:PutObject",\n      "s3:AbortMultipartUpload",',
        '"s3:PutObject",\n      "s3:DeleteObject",\n      "s3:AbortMultipartUpload",',
        1,
    )
    assert any("WriteMapData" in item for item in checker.module_errors(widened))
    dropped = module.replace('        "raw/",\n', "", 1)
    assert any("ListLakePrefixes" in item for item in checker.module_errors(dropped))

    plan_spec = importlib.util.spec_from_file_location(
        "check_airports_map_plan", ROOT / "scripts" / "check_airports_map_plan.py"
    )
    plan = importlib.util.module_from_spec(plan_spec)
    plan_spec.loader.exec_module(plan)
    assert plan.self_test() == []
