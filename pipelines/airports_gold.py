"""Gold rows for the mega airport job.

These functions are the row rules. They use the standard library only, so
tests can run them without Spark. The Glue job applies the same rules and
then joins in Spark. ``skew_mode`` does not change the row values. It only
changes the Spark plan: Adaptive Query Execution, or a salted join.

``flight_date`` is the UTC date on ``scheduled_departure_at`` (the first 10
characters). A check-in the evening before still belongs to that flight date.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta

HORIZON_START = date(2026, 4, 1)
HORIZON_DAYS = 60
MAX_DAYS = 60
SALT_BUCKETS = 16
SKEW_MODES = ("aqe", "salt")
PARTITION = "flight_date"

TABLES = (
    "flight_facts",
    "pax_journeys",
    "weather_impact",
    "fuel_by_route",
    "airport_daily_ops",
    "od_matrix",
)

# Column order written to Parquet. flight_date is the partition column.
TABLE_FIELDS = {
    "flight_facts": [
        "flight_id",
        "flight_number",
        "airline_iata",
        "tail_number",
        "aircraft_type",
        "origin_iata",
        "destination_iata",
        "scheduled_departure_at",
        "scheduled_arrival_at",
        "actual_departure_at",
        "actual_arrival_at",
        "delay_minutes",
        "delay_reason",
        "status",
        "cancelled",
        "rerouted",
        "diverted",
        "flight_date",
    ],
    "pax_journeys": [
        "passenger_id",
        "passenger_name",
        "flight_id",
        "airline_iata",
        "airline_name",
        "origin_iata",
        "origin_city",
        "destination_iata",
        "destination_city",
        "aircraft_type",
        "aircraft_type_name",
        "tail_number",
        "seats",
        "checked_in",
        "bag_dropped",
        "boarded",
        "no_show",
        "bags",
        "seat",
        "flight_date",
    ],
    "weather_impact": [
        "flight_id",
        "origin_iata",
        "destination_iata",
        "scheduled_departure_at",
        "delay_minutes",
        "status",
        "flight_category",
        "precip",
        "wind_speed_kt",
        "airport_closed",
        "delayed",
        "flight_date",
    ],
    "fuel_by_route": [
        "origin_iata",
        "destination_iata",
        "flights",
        "planned_fuel_kg",
        "uplift_kg",
        "flight_date",
    ],
    "airport_daily_ops": [
        "airport_iata",
        "departures",
        "arrivals",
        "cancellations",
        "avg_departure_delay_minutes",
        "flight_date",
    ],
    "od_matrix": [
        "origin_iata",
        "destination_iata",
        "flights",
        "passengers",
        "boarded",
        "flight_date",
    ],
}


def operating_dates(start_text: str, days_text: str) -> list[str]:
    """Dates the job will read and overwrite, inclusive of the start date.

    A run of more than one day stays inside 2026-04-01 through 2026-05-30.
    One day (``days`` is 1) may be any operating date on or after 2026-04-01,
    which is what the daily scheduler passes.
    """
    try:
        start = datetime.strptime(start_text, "%Y-%m-%d").date()
    except ValueError as exc:
        raise ValueError(f"start_date must be YYYY-MM-DD, got {start_text!r}") from exc
    try:
        days = int(days_text)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"days must be an integer, got {days_text!r}") from exc
    if days < 1 or days > MAX_DAYS:
        raise ValueError(f"days must be from 1 to {MAX_DAYS}, got {days}")
    horizon_end = HORIZON_START + timedelta(days=HORIZON_DAYS - 1)
    dates = []
    for offset in range(days):
        day = start + timedelta(days=offset)
        if day < HORIZON_START or (day > horizon_end and days != 1):
            raise ValueError(
                f"{day.isoformat()} is outside {HORIZON_START.isoformat()}..{horizon_end.isoformat()}"
            )
        dates.append(day.isoformat())
    return dates


def spark_conf(skew_mode: str) -> dict[str, str]:
    """Spark settings for one mode. AQE stays on. Salt turns skew-join off.

    Salt mode still coalesces tiny partitions. It does not let AQE split a
    hot key, because that would hide whether the salt did the work.
    """
    if skew_mode not in SKEW_MODES:
        raise ValueError(f"skew_mode must be aqe or salt, got {skew_mode!r}")
    return {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true" if skew_mode == "aqe" else "false",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "67108864",
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.sql.sources.partitionColumnTypeInference.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
    }


def salt_buckets(skew_mode: str) -> int:
    """How many copies of the small side the salted join builds. Zero for AQE."""
    if skew_mode not in SKEW_MODES:
        raise ValueError(f"skew_mode must be aqe or salt, got {skew_mode!r}")
    return SALT_BUCKETS if skew_mode == "salt" else 0


EVENT_STREAMS = (
    "flight_events",
    "passenger_events",
    "fuel_records",
    "weather_reports",
)
# S3 rejects an object key longer than 1024 bytes with HTTP 400.
S3_KEY_MAX_BYTES = 1024


def event_paths(root: str, stream: str, dates: list[str]) -> list[str]:
    """One ``dt=`` directory per day.

    Spark's JSON reader treats a Python string as a single path. Joining 60
    ``s3://`` URIs with commas makes that one key thousands of bytes long.
    S3 answers with HTTP 400. A list of separate paths stays under the limit
    and reads the same files a one-day run reads.
    """
    if stream not in EVENT_STREAMS:
        raise ValueError(f"unknown event stream {stream!r}")
    if not dates:
        raise ValueError("dates must not be empty")
    base = root if root.endswith("/") else root + "/"
    paths = []
    for day in dates:
        if len(day) != 10 or day[4] != "-" or day[7] != "-":
            raise ValueError(f"date must be YYYY-MM-DD, got {day!r}")
        path = f"{base}{stream}/dt={day}"
        if any(char in path for char in ",{}* \n"):
            raise ValueError(f"refusing path with a glob or a comma: {path}")
        key = path.split("://", 1)[-1].split("/", 1)[-1]
        if len(key.encode("utf-8")) > S3_KEY_MAX_BYTES:
            raise ValueError(f"path key is longer than {S3_KEY_MAX_BYTES} bytes")
        paths.append(path)
    return paths


def flight_date_of(scheduled_departure_at: str) -> str:
    if len(scheduled_departure_at) < 10:
        raise ValueError(f"scheduled_departure_at is not a timestamp: {scheduled_departure_at!r}")
    return scheduled_departure_at[:10]


def hour_key(timestamp: str) -> str:
    """``YYYY-MM-DDTHH`` so a flight meets the weather report for that hour."""
    if len(timestamp) < 13:
        raise ValueError(f"timestamp is too short: {timestamp!r}")
    return timestamp[:13]


def collapse_flight(events: list[dict]) -> dict:
    """One flight from its events. The latest ``event_id`` wins status and route."""
    ordered = sorted(events, key=lambda event: event["event_id"])
    scheduled = next(event for event in ordered if event["event_type"] == "FlightScheduled")
    latest = ordered[-1]
    departed = [event["occurred_at"] for event in ordered if event["event_type"] == "FlightDeparted"]
    arrived = [event["occurred_at"] for event in ordered if event["event_type"] == "FlightArrived"]
    return {
        "flight_id": scheduled["flight_id"],
        "flight_number": scheduled["flight_number"],
        "airline_iata": scheduled["airline_iata"],
        "tail_number": scheduled["tail_number"],
        "aircraft_type": scheduled["aircraft_type"],
        "origin_iata": scheduled["origin_iata"],
        "destination_iata": latest["destination_iata"],
        "scheduled_departure_at": scheduled["scheduled_departure_at"],
        "scheduled_arrival_at": scheduled["scheduled_arrival_at"],
        "actual_departure_at": departed[-1] if departed else None,
        "actual_arrival_at": arrived[-1] if arrived else None,
        "delay_minutes": int(latest["delay_minutes"]),
        "delay_reason": latest["delay_reason"],
        "status": latest["status"],
        "cancelled": any(event["event_type"] == "FlightCancelled" for event in ordered),
        "rerouted": any(event["event_type"] == "FlightRerouted" for event in ordered),
        "diverted": any(event["status"] == "diverted" for event in ordered),
        "flight_date": flight_date_of(scheduled["scheduled_departure_at"]),
    }


def collapse_flights(events: list[dict]) -> list[dict]:
    grouped: dict[str, list[dict]] = defaultdict(list)
    for event in events:
        grouped[event["flight_id"]].append(event)
    return [collapse_flight(group) for group in grouped.values()]


def collapse_passenger(events: list[dict]) -> dict:
    """One passenger on one flight. Flags are true if that event type occurred."""
    ordered = sorted(events, key=lambda event: event["event_id"])
    latest = ordered[-1]
    types = {event["event_type"] for event in ordered}
    seat = None
    for event in ordered:
        if event.get("seat"):
            seat = event["seat"]
    return {
        "passenger_id": latest["passenger_id"],
        "passenger_name": latest["passenger_name"],
        "flight_id": latest["flight_id"],
        "airline_iata": latest["airline_iata"],
        "origin_iata": latest["origin_iata"],
        "destination_iata": latest["destination_iata"],
        "checked_in": "PassengerCheckedIn" in types,
        "bag_dropped": "BagDropped" in types,
        "boarded": "PassengerBoarded" in types,
        "no_show": "PassengerNoShow" in types,
        "bags": max(int(event["bags"]) for event in ordered),
        "seat": seat,
    }


def collapse_passengers(events: list[dict]) -> list[dict]:
    grouped: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for event in events:
        grouped[(event["passenger_id"], event["flight_id"])].append(event)
    return [collapse_passenger(group) for group in grouped.values()]


def collapse_fuel(records: list[dict]) -> list[dict]:
    """The latest fuel event for each flight. ``event_id`` order is the revision order."""
    grouped: dict[str, list[dict]] = defaultdict(list)
    for record in records:
        grouped[record["flight_id"]].append(record)
    rows = []
    for group in grouped.values():
        latest = max(group, key=lambda record: record["event_id"])
        rows.append(
            {
                "flight_id": latest["flight_id"],
                "origin_iata": latest["origin_iata"],
                "destination_iata": latest["destination_iata"],
                "planned_fuel_kg": float(latest["planned_fuel_kg"]),
                "uplift_kg": float(latest["uplift_kg"]),
            }
        )
    return rows


def _index(rows: list[dict], key: str) -> dict:
    return {row[key]: row for row in rows}


def build_tables(
    flights: list[dict],
    passengers: list[dict],
    fuel: list[dict],
    weather: list[dict],
    airports: list[dict],
    aircraft: list[dict],
    aircraft_types: list[dict],
    airlines: list[dict],
    *,
    dates: list[str],
) -> dict[str, list[dict]]:
    """Every gold table for ``dates``. Row values do not depend on skew mode."""
    wanted = set(dates)
    facts = [row for row in collapse_flights(flights) if row["flight_date"] in wanted]
    facts_by = _index(facts, "flight_id")
    airports_by = _index(airports, "iata")
    tails = _index(aircraft, "tail_number")
    types_by = _index(aircraft_types, "icao")
    airlines_by = _index(airlines, "iata")
    weather_by = {(row["airport_iata"], hour_key(row["observed_at"])): row for row in weather}

    journeys = []
    for passenger in collapse_passengers(passengers):
        flight = facts_by.get(passenger["flight_id"])
        if flight is None:
            continue
        origin = airports_by.get(flight["origin_iata"], {})
        destination = airports_by.get(flight["destination_iata"], {})
        tail = tails.get(flight["tail_number"], {})
        aircraft_type = types_by.get(flight["aircraft_type"], {})
        airline = airlines_by.get(flight["airline_iata"], {})
        journeys.append(
            {
                "passenger_id": passenger["passenger_id"],
                "passenger_name": passenger["passenger_name"],
                "flight_id": flight["flight_id"],
                "airline_iata": flight["airline_iata"],
                "airline_name": airline.get("name"),
                "origin_iata": flight["origin_iata"],
                "origin_city": origin.get("city"),
                "destination_iata": flight["destination_iata"],
                "destination_city": destination.get("city"),
                "aircraft_type": flight["aircraft_type"],
                "aircraft_type_name": aircraft_type.get("name"),
                "tail_number": flight["tail_number"],
                "seats": tail.get("seats"),
                "checked_in": passenger["checked_in"],
                "bag_dropped": passenger["bag_dropped"],
                "boarded": passenger["boarded"],
                "no_show": passenger["no_show"],
                "bags": passenger["bags"],
                "seat": passenger["seat"],
                "flight_date": flight["flight_date"],
            }
        )

    impact = []
    for flight in facts:
        report = weather_by.get((flight["origin_iata"], hour_key(flight["scheduled_departure_at"])))
        impact.append(
            {
                "flight_id": flight["flight_id"],
                "origin_iata": flight["origin_iata"],
                "destination_iata": flight["destination_iata"],
                "scheduled_departure_at": flight["scheduled_departure_at"],
                "delay_minutes": flight["delay_minutes"],
                "status": flight["status"],
                "flight_category": None if report is None else report["flight_category"],
                "precip": None if report is None else report["precip"],
                "wind_speed_kt": None if report is None else int(report["wind_speed_kt"]),
                "airport_closed": None if report is None else bool(report["airport_closed"]),
                "delayed": flight["delay_minutes"] > 0,
                "flight_date": flight["flight_date"],
            }
        )

    fuel_groups: dict[tuple[str, str, str], list[dict]] = defaultdict(list)
    for record in collapse_fuel(fuel):
        flight = facts_by.get(record["flight_id"])
        if flight is None:
            continue
        fuel_groups[(flight["flight_date"], flight["origin_iata"], flight["destination_iata"])].append(record)
    fuel_rows = []
    for (flight_date, origin, destination), group in fuel_groups.items():
        fuel_rows.append(
            {
                "origin_iata": origin,
                "destination_iata": destination,
                "flights": len(group),
                "planned_fuel_kg": round(sum(row["planned_fuel_kg"] for row in group), 2),
                "uplift_kg": round(sum(row["uplift_kg"] for row in group), 2),
                "flight_date": flight_date,
            }
        )

    departures: dict[tuple[str, str], list[dict]] = defaultdict(list)
    arrivals: dict[tuple[str, str], int] = defaultdict(int)
    for flight in facts:
        departures[(flight["flight_date"], flight["origin_iata"])].append(flight)
        if not flight["cancelled"]:
            arrivals[(flight["flight_date"], flight["destination_iata"])] += 1
    airports_seen = set(departures) | set(arrivals)
    ops = []
    for flight_date, airport in sorted(airports_seen):
        left = departures.get((flight_date, airport), [])
        delays = [row["delay_minutes"] for row in left]
        ops.append(
            {
                "airport_iata": airport,
                "departures": len(left),
                "arrivals": arrivals.get((flight_date, airport), 0),
                "cancellations": sum(1 for row in left if row["cancelled"]),
                "avg_departure_delay_minutes": round(sum(delays) / len(delays), 2) if delays else 0.0,
                "flight_date": flight_date,
            }
        )

    od_passengers: dict[tuple[str, str, str], int] = defaultdict(int)
    od_boarded: dict[tuple[str, str, str], int] = defaultdict(int)
    for journey in journeys:
        key = (journey["flight_date"], journey["origin_iata"], journey["destination_iata"])
        od_passengers[key] += 1
        if journey["boarded"] and not journey["no_show"]:
            od_boarded[key] += 1
    od_flights: dict[tuple[str, str, str], int] = defaultdict(int)
    for flight in facts:
        od_flights[(flight["flight_date"], flight["origin_iata"], flight["destination_iata"])] += 1
    matrix = []
    for key in sorted(set(od_flights) | set(od_passengers)):
        flight_date, origin, destination = key
        matrix.append(
            {
                "origin_iata": origin,
                "destination_iata": destination,
                "flights": od_flights.get(key, 0),
                "passengers": od_passengers.get(key, 0),
                "boarded": od_boarded.get(key, 0),
                "flight_date": flight_date,
            }
        )

    tables = {
        "flight_facts": facts,
        "pax_journeys": journeys,
        "weather_impact": impact,
        "fuel_by_route": fuel_rows,
        "airport_daily_ops": ops,
        "od_matrix": matrix,
    }
    missing = [name for name in TABLES if name not in tables]
    if missing:
        raise RuntimeError(f"build_tables dropped {missing}")
    return tables
