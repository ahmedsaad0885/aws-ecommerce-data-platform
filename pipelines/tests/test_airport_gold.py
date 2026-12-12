"""Row rules for the airport gold tables. One test also runs the Spark plan."""

import json
from pathlib import Path

import pytest

from pipelines import airports_gold as gold

ROOT = Path(__file__).resolve().parents[2]
SAMPLES = ROOT / "data" / "samples" / "airports"


def _load(name: str) -> list[dict]:
    path = SAMPLES / name
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return rows


def _tiny():
    flights = [
        {
            "event_id": "fev_00000001",
            "event_type": "FlightScheduled",
            "occurred_at": "2026-04-01T00:12:00Z",
            "flight_id": "flt_1",
            "flight_number": "DL1000",
            "airline_iata": "DL",
            "tail_number": "T-DL0001",
            "aircraft_type": "B738",
            "origin_iata": "ATL",
            "destination_iata": "STL",
            "scheduled_departure_at": "2026-04-01T12:30:00Z",
            "scheduled_arrival_at": "2026-04-01T13:46:00Z",
            "delay_minutes": 0,
            "delay_reason": None,
            "status": "scheduled",
        },
        {
            "event_id": "fev_00000002",
            "event_type": "FlightDelayed",
            "occurred_at": "2026-04-01T12:00:00Z",
            "flight_id": "flt_1",
            "flight_number": "DL1000",
            "airline_iata": "DL",
            "tail_number": "T-DL0001",
            "aircraft_type": "B738",
            "origin_iata": "ATL",
            "destination_iata": "STL",
            "scheduled_departure_at": "2026-04-01T12:30:00Z",
            "scheduled_arrival_at": "2026-04-01T13:46:00Z",
            "delay_minutes": 25,
            "delay_reason": "weather",
            "status": "delayed",
        },
        {
            "event_id": "fev_00000003",
            "event_type": "FlightDeparted",
            "occurred_at": "2026-04-01T12:55:00Z",
            "flight_id": "flt_1",
            "flight_number": "DL1000",
            "airline_iata": "DL",
            "tail_number": "T-DL0001",
            "aircraft_type": "B738",
            "origin_iata": "ATL",
            "destination_iata": "STL",
            "scheduled_departure_at": "2026-04-01T12:30:00Z",
            "scheduled_arrival_at": "2026-04-01T13:46:00Z",
            "delay_minutes": 25,
            "delay_reason": "weather",
            "status": "departed",
        },
        {
            "event_id": "fev_00000010",
            "event_type": "FlightScheduled",
            "occurred_at": "2026-04-02T00:00:00Z",
            "flight_id": "flt_2",
            "flight_number": "DL1001",
            "airline_iata": "DL",
            "tail_number": "T-DL0002",
            "aircraft_type": "A20N",
            "origin_iata": "LAX",
            "destination_iata": "ORD",
            "scheduled_departure_at": "2026-04-02T08:00:00Z",
            "scheduled_arrival_at": "2026-04-02T14:00:00Z",
            "delay_minutes": 0,
            "delay_reason": None,
            "status": "scheduled",
        },
        {
            "event_id": "fev_00000011",
            "event_type": "FlightCancelled",
            "occurred_at": "2026-04-02T07:00:00Z",
            "flight_id": "flt_2",
            "flight_number": "DL1001",
            "airline_iata": "DL",
            "tail_number": "T-DL0002",
            "aircraft_type": "A20N",
            "origin_iata": "LAX",
            "destination_iata": "ORD",
            "scheduled_departure_at": "2026-04-02T08:00:00Z",
            "scheduled_arrival_at": "2026-04-02T14:00:00Z",
            "delay_minutes": 0,
            "delay_reason": None,
            "status": "cancelled",
        },
    ]
    passengers = [
        {
            "event_id": "pev_00000001",
            "event_type": "PassengerCheckedIn",
            "passenger_id": "pax_1",
            "passenger_name": "Reese Vale",
            "flight_id": "flt_1",
            "airline_iata": "DL",
            "origin_iata": "ATL",
            "destination_iata": "STL",
            "bags": 1,
            "seat": "24B",
        },
        {
            "event_id": "pev_00000002",
            "event_type": "PassengerBoarded",
            "passenger_id": "pax_1",
            "passenger_name": "Reese Vale",
            "flight_id": "flt_1",
            "airline_iata": "DL",
            "origin_iata": "ATL",
            "destination_iata": "STL",
            "bags": 1,
            "seat": "24B",
        },
        {
            "event_id": "pev_00000003",
            "event_type": "PassengerNoShow",
            "passenger_id": "pax_2",
            "passenger_name": "Mina Cole",
            "flight_id": "flt_1",
            "airline_iata": "DL",
            "origin_iata": "ATL",
            "destination_iata": "STL",
            "bags": 0,
            "seat": None,
        },
    ]
    fuel = [
        {
            "event_id": "fue_00000001",
            "flight_id": "flt_1",
            "origin_iata": "ATL",
            "destination_iata": "STL",
            "planned_fuel_kg": "1000.00",
            "uplift_kg": "1100.00",
        },
        {
            "event_id": "fue_00000002",
            "flight_id": "flt_1",
            "origin_iata": "ATL",
            "destination_iata": "STL",
            "planned_fuel_kg": "1200.50",
            "uplift_kg": "1300.50",
        },
    ]
    weather = [
        {
            "airport_iata": "ATL",
            "observed_at": "2026-04-01T12:00:00Z",
            "wind_speed_kt": 18,
            "precip": "rain",
            "flight_category": "MVFR",
            "airport_closed": False,
        }
    ]
    airports = [
        {"iata": "ATL", "city": "Atlanta"},
        {"iata": "STL", "city": "St. Louis"},
        {"iata": "LAX", "city": "Los Angeles"},
        {"iata": "ORD", "city": "Chicago"},
    ]
    aircraft = [
        {"tail_number": "T-DL0001", "seats": 160},
        {"tail_number": "T-DL0002", "seats": 180},
    ]
    aircraft_types = [
        {"icao": "B738", "name": "737-800"},
        {"icao": "A20N", "name": "A320neo"},
    ]
    airlines = [{"iata": "DL", "name": "Delta"}]
    return flights, passengers, fuel, weather, airports, aircraft, aircraft_types, airlines


def test_sixty_day_paths_are_separate_and_inside_the_horizon():
    root = "s3://ecom-737334244495-dev-lake/raw/airports/"
    dates = gold.operating_dates("2026-04-01", "60")
    assert dates[0] == "2026-04-01"
    assert dates[-1] == "2026-05-30"
    assert len(dates) == 60
    one = gold.event_paths(root, "flight_events", ["2026-04-01"])
    assert one == [root + "flight_events/dt=2026-04-01"]
    for stream in gold.EVENT_STREAMS:
        paths = gold.event_paths(root, stream, dates)
        assert len(paths) == 60
        assert len(set(paths)) == 60
        for path, day in zip(paths, dates):
            assert path == f"{root}{stream}/dt={day}"
            assert "," not in path and "{" not in path and "*" not in path
            assert path.count("s3://") == 1
            key = path.split("/", 3)[-1]
            assert len(key.encode("utf-8")) < gold.S3_KEY_MAX_BYTES
        joined = ",".join(paths)
        assert len(joined.encode("utf-8")) > gold.S3_KEY_MAX_BYTES


def test_one_later_day_is_a_valid_gold_window():
    assert gold.operating_dates("2026-06-01", "1") == ["2026-06-01"]
    with pytest.raises(ValueError):
        gold.operating_dates("2026-06-01", "2")
    with pytest.raises(ValueError):
        gold.operating_dates("2026-03-31", "1")


def test_date_window_rejects_a_day_past_the_horizon():
    assert gold.operating_dates("2026-04-01", "1") == ["2026-04-01"]
    assert gold.operating_dates("2026-04-01", "60")[-1] == "2026-05-30"
    with pytest.raises(ValueError):
        gold.operating_dates("2026-04-01", "61")
    with pytest.raises(ValueError):
        gold.operating_dates("2026-05-30", "2")


def test_skew_mode_changes_the_plan_and_not_the_row_rules():
    aqe = gold.spark_conf("aqe")
    salt = gold.spark_conf("salt")
    assert aqe["spark.sql.adaptive.enabled"] == "true"
    assert aqe["spark.sql.adaptive.skewJoin.enabled"] == "true"
    assert salt["spark.sql.adaptive.enabled"] == "true"
    assert salt["spark.sql.adaptive.skewJoin.enabled"] == "false"
    assert aqe["spark.sql.sources.partitionOverwriteMode"] == "dynamic"
    assert gold.salt_buckets("aqe") == 0
    assert gold.salt_buckets("salt") == 16
    with pytest.raises(ValueError):
        gold.spark_conf("broadcast")


def test_one_day_keeps_that_flight_date_and_the_latest_fuel_event():
    tables = gold.build_tables(*_tiny(), dates=["2026-04-01"])
    facts = {row["flight_id"]: row for row in tables["flight_facts"]}
    assert set(facts) == {"flt_1"}
    assert facts["flt_1"]["status"] == "departed"
    assert facts["flt_1"]["delay_minutes"] == 25
    assert facts["flt_1"]["delay_reason"] == "weather"
    assert facts["flt_1"]["actual_departure_at"] == "2026-04-01T12:55:00Z"
    assert facts["flt_1"]["cancelled"] is False
    assert facts["flt_1"]["flight_date"] == "2026-04-01"
    journeys = {row["passenger_id"]: row for row in tables["pax_journeys"]}
    assert journeys["pax_1"]["boarded"] is True
    assert journeys["pax_1"]["origin_city"] == "Atlanta"
    assert journeys["pax_1"]["destination_city"] == "St. Louis"
    assert journeys["pax_1"]["aircraft_type_name"] == "737-800"
    assert journeys["pax_1"]["airline_name"] == "Delta"
    assert journeys["pax_1"]["seats"] == 160
    assert journeys["pax_2"]["no_show"] is True
    assert journeys["pax_2"]["boarded"] is False
    impact = tables["weather_impact"][0]
    assert impact["flight_category"] == "MVFR"
    assert impact["delayed"] is True
    fuel = tables["fuel_by_route"]
    assert len(fuel) == 1
    assert fuel[0]["flights"] == 1
    assert fuel[0]["planned_fuel_kg"] == 1200.50
    ops = {row["airport_iata"]: row for row in tables["airport_daily_ops"]}
    assert ops["ATL"]["departures"] == 1
    assert ops["ATL"]["cancellations"] == 0
    assert ops["STL"]["arrivals"] == 1
    matrix = tables["od_matrix"][0]
    assert matrix["flights"] == 1
    assert matrix["passengers"] == 2
    assert matrix["boarded"] == 1


def test_a_later_day_is_not_written_when_the_window_is_one_day():
    tables = gold.build_tables(*_tiny(), dates=["2026-04-01"])
    assert all(row["flight_date"] == "2026-04-01" for rows in tables.values() for row in rows)
    both = gold.build_tables(*_tiny(), dates=["2026-04-01", "2026-04-02"])
    assert {row["flight_id"] for row in both["flight_facts"]} == {"flt_1", "flt_2"}
    cancelled = next(row for row in both["flight_facts"] if row["flight_id"] == "flt_2")
    assert cancelled["cancelled"] is True
    ops = next(row for row in both["airport_daily_ops"] if row["airport_iata"] == "LAX")
    assert ops["departures"] == 1
    assert ops["cancellations"] == 1
    assert ops["arrivals"] == 0


def test_catalog_columns_match_the_transform_fields():
    catalog = json.loads(
        (ROOT / "infra" / "modules" / "analytics" / "airport_gold_tables.json").read_text(encoding="utf-8")
    )
    prefixes = {
        "gold_airport_flight_facts": ("flight_facts", "gold/airports/flight_facts/"),
        "gold_airport_pax_journeys": ("pax_journeys", "gold/airports/pax_journeys/"),
        "gold_airport_weather_impact": ("weather_impact", "gold/airports/weather_impact/"),
        "gold_airport_fuel_by_route": ("fuel_by_route", "gold/airports/fuel_by_route/"),
        "gold_airport_daily_ops": ("airport_daily_ops", "gold/airports/airport_daily_ops/"),
        "gold_airport_od_matrix": ("od_matrix", "gold/airports/od_matrix/"),
    }
    assert set(catalog) == set(prefixes)
    for name, (short, prefix) in prefixes.items():
        table = catalog[name]
        columns = [column["name"] for column in table["columns"]]
        assert columns == [field for field in gold.TABLE_FIELDS[short] if field != "flight_date"]
        assert table["prefix"] == prefix
        assert table["format"] == "parquet"
        assert table["projection"]["column"] == "flight_date"
        assert table["projection"]["range"] == "2026-04-01,NOW+1DAY"
        assert table["projection"]["template_suffix"] == "flight_date=${flight_date}/"
        assert [(key["name"], key["type"]) for key in table["partition_keys"]] == [("flight_date", "string")]


def test_spark_plan_matches_the_python_rules_on_the_sample():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from pipelines.glue_airports import (
        AIRCRAFT_SCHEMA,
        AIRCRAFT_TYPE_SCHEMA,
        AIRLINE_SCHEMA,
        AIRPORT_SCHEMA,
        FLIGHT_SCHEMA,
        FUEL_SCHEMA,
        PASSENGER_SCHEMA,
        WEATHER_SCHEMA,
        build_frames,
    )

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("airport-gold-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    try:
        def frame(filename, schema):
            return spark.read.schema(schema).json(str(SAMPLES / filename))

        dates = ["2026-04-01", "2026-04-02"]
        expected = gold.build_tables(
            _load("flight_events.ndjson"),
            _load("passenger_events.ndjson"),
            _load("fuel_records.ndjson"),
            _load("weather_reports.ndjson"),
            _load("airports.ndjson"),
            _load("aircraft.ndjson"),
            _load("aircraft_types.ndjson"),
            _load("airlines.ndjson"),
            dates=dates,
        )
        built = build_frames(
            spark,
            flights=frame("flight_events.ndjson", FLIGHT_SCHEMA),
            passengers=frame("passenger_events.ndjson", PASSENGER_SCHEMA),
            fuel=frame("fuel_records.ndjson", FUEL_SCHEMA),
            weather=frame("weather_reports.ndjson", WEATHER_SCHEMA),
            airports=frame("airports.ndjson", AIRPORT_SCHEMA),
            aircraft=frame("aircraft.ndjson", AIRCRAFT_SCHEMA),
            aircraft_types=frame("aircraft_types.ndjson", AIRCRAFT_TYPE_SCHEMA),
            airlines=frame("airlines.ndjson", AIRLINE_SCHEMA),
            dates=dates,
            skew_mode="aqe",
        )
        hive = {
            "string": "string",
            "int": "int",
            "bigint": "bigint",
            "long": "bigint",
            "double": "double",
            "float": "float",
            "boolean": "boolean",
            "date": "date",
            "timestamp": "timestamp",
        }
        catalog = json.loads(
            (ROOT / "infra" / "modules" / "analytics" / "airport_gold_tables.json").read_text(encoding="utf-8")
        )
        catalog_names = {
            "flight_facts": "gold_airport_flight_facts",
            "pax_journeys": "gold_airport_pax_journeys",
            "weather_impact": "gold_airport_weather_impact",
            "fuel_by_route": "gold_airport_fuel_by_route",
            "airport_daily_ops": "gold_airport_daily_ops",
            "od_matrix": "gold_airport_od_matrix",
        }
        for short, table_name in catalog_names.items():
            spark_types = {
                field.name: hive[field.dataType.simpleString()]
                for field in built[short].schema.fields
            }
            catalog_types = {
                column["name"]: column["type"] for column in catalog[table_name]["columns"]
            }
            catalog_types["flight_date"] = catalog[table_name]["partition_keys"][0]["type"]
            assert spark_types == catalog_types
        for name in gold.TABLES:
            assert built[name].count() == len(expected[name])
        spark_ids = {row.flight_id for row in built["flight_facts"].select("flight_id").collect()}
        assert spark_ids == {row["flight_id"] for row in expected["flight_facts"]}
        atl = built["airport_daily_ops"].filter("airport_iata = 'ATL'").collect()
        python_atl = [row for row in expected["airport_daily_ops"] if row["airport_iata"] == "ATL"]
        assert sum(row.departures for row in atl) == sum(row["departures"] for row in python_atl)
    finally:
        spark.stop()
