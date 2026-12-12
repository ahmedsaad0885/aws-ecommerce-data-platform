"""Compact JSON snapshots for the airport flight map.

The Glue job ``ecom-737334244495-dev-airports-map-export`` reads the lake and
writes three kinds of object under the map bucket:

* ``data/manifest.json`` — sorted flight dates and 60-day KPIs
* ``data/airports.json`` — one row per airport, with coordinates
* ``data/days/YYYY-MM-DD.json`` — that day's KPIs, airport ops, top routes,
  and about 1,500 flights to animate

Everything above ``run_job`` is ordinary Python. Unit tests call those
functions directly. Spark and boto3 are imported only when the Glue job
runs, so the tests do not start a cluster and do not talk to AWS.

The animated flight list is a sample. The KPIs are the full day. A browser
cannot scan the gold Parquet at 60 frames a second; this job is the serving
copy.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from datetime import date, datetime, timezone

HORIZON_START = date(2026, 4, 1)
HORIZON_END = date(2026, 5, 30)
FLIGHT_CAP = 1500
# 15 minutes is the cutoff used on the map. A shorter slip stays on time.
DELAY_ON_TIME_MINUTES = 15
TOP_ROUTES_PER_ORIGIN = 4
TOP_ROUTES_CAP = 360
MAX_DAY_BYTES = 300_000
MIN_AIRBORNE_MINUTES = 20

# Compact flight tuple. The browser reads these positions. Do not reorder.
FLIGHT_FIELDS = (
    "flight_number",
    "airline_iata",
    "origin_iata",
    "destination_iata",
    "dep_min",
    "arr_min",
    "delay_minutes",
    "status_code",
    "aircraft_type",
)
# O on time, D delayed, X cancelled, V diverted, R rerouted.
STATUS_ON_TIME = "O"
STATUS_DELAYED = "D"
STATUS_CANCELLED = "X"
STATUS_DIVERTED = "V"
STATUS_REROUTED = "R"
RARE_STATUSES = {STATUS_CANCELLED, STATUS_DIVERTED, STATUS_REROUTED}

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
LAKE_BUCKET = "ecom-737334244495-dev-lake"
MAP_BUCKET = "ecom-737334244495-dev-airports-map"


def as_float(value: object) -> float:
    if value is None or value is False:
        return 0.0
    if isinstance(value, bool):
        return 1.0
    try:
        number = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0.0
    if number != number:
        return 0.0
    return number


def as_int(value: object) -> int:
    return int(as_float(value))


def as_bool(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "t", "yes"}
    if isinstance(value, (int, float)) and value == value:
        return value != 0
    return False


def as_date_text(value: object) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return str(value or "")[:10]


def in_horizon(day: str) -> bool:
    if not DATE_RE.fullmatch(day or ""):
        return False
    try:
        value = date.fromisoformat(day)
    except ValueError:
        return False
    return HORIZON_START <= value <= HORIZON_END


def status_code(row: dict) -> str:
    """One letter the map can color. Cancelled wins, then diverted, then rerouted."""
    status = str(row.get("status") or "").strip().lower()
    if as_bool(row.get("cancelled")) or status == "cancelled":
        return STATUS_CANCELLED
    if as_bool(row.get("diverted")) or status == "diverted":
        return STATUS_DIVERTED
    if as_bool(row.get("rerouted")) or status == "rerouted":
        return STATUS_REROUTED
    if status == "delayed" or as_int(row.get("delay_minutes")) >= DELAY_ON_TIME_MINUTES:
        return STATUS_DELAYED
    return STATUS_ON_TIME


def minutes_after_midnight(flight_date: str, timestamp: object) -> int | None:
    """Minutes from 00:00 UTC on ``flight_date``. The next UTC day is 1440 and up."""
    if timestamp is None:
        return None
    text = str(timestamp).strip()
    if len(text) < 16 or text[10] not in {"T", " "}:
        return None
    try:
        day = date.fromisoformat(text[:10])
        base = date.fromisoformat(flight_date)
        hour = int(text[11:13])
        minute = int(text[14:16])
    except ValueError:
        return None
    if hour < 0 or hour > 23 or minute < 0 or minute > 59:
        return None
    return (day - base).days * 1440 + hour * 60 + minute


def flight_window(row: dict, flight_date: str) -> tuple[int, int]:
    """Departure and arrival minutes. Actual times win. The span is at least 20 minutes."""
    departure = minutes_after_midnight(flight_date, row.get("actual_departure_at"))
    if departure is None:
        departure = minutes_after_midnight(flight_date, row.get("scheduled_departure_at"))
    arrival = minutes_after_midnight(flight_date, row.get("actual_arrival_at"))
    if arrival is None:
        arrival = minutes_after_midnight(flight_date, row.get("scheduled_arrival_at"))
    scheduled_departure = minutes_after_midnight(flight_date, row.get("scheduled_departure_at"))
    scheduled_arrival = minutes_after_midnight(flight_date, row.get("scheduled_arrival_at"))
    duration = MIN_AIRBORNE_MINUTES
    if (
        scheduled_departure is not None
        and scheduled_arrival is not None
        and scheduled_arrival > scheduled_departure
    ):
        duration = max(MIN_AIRBORNE_MINUTES, scheduled_arrival - scheduled_departure)
    if departure is None:
        departure = 0
    if arrival is None or arrival <= departure:
        arrival = departure + duration
    return departure, arrival


def _prepared(rows: list[dict], flight_date: str) -> list[dict]:
    prepared = []
    for seq, row in enumerate(rows):
        if not _animatable(row):
            continue
        item = dict(row)
        departure, _arrival = flight_window(item, flight_date)
        item["_dep"] = departure
        item["_status"] = status_code(item)
        item["_seq"] = seq
        prepared.append(item)
    prepared.sort(key=_flight_sort_key)
    return prepared


def _animatable(row: dict) -> bool:
    origin = row.get("origin_iata")
    destination = row.get("destination_iata")
    return bool(origin and destination and origin != destination and row.get("flight_number"))


def _flight_sort_key(row: dict) -> tuple:
    return (
        int(row.get("_dep") or 0),
        str(row.get("flight_number") or ""),
        str(row.get("origin_iata") or ""),
        str(row.get("destination_iata") or ""),
        int(row.get("_seq") or 0),
    )


def _departure_hour(minute: int) -> int:
    if minute < 0:
        return 0
    if minute >= 1440:
        return 23
    return minute // 60


def _round_robin(group: list[dict], need: int) -> list[dict]:
    by_origin: dict[str, list[dict]] = defaultdict(list)
    for row in group:
        by_origin[str(row.get("origin_iata") or "")].append(row)
    picked: list[dict] = []
    index = 0
    while len(picked) < need:
        progressed = False
        for origin in sorted(by_origin):
            bucket = by_origin[origin]
            if index < len(bucket):
                picked.append(bucket[index])
                progressed = True
                if len(picked) >= need:
                    break
        if not progressed:
            break
        index += 1
    return picked


def _sample_by_hour(rows: list[dict], cap: int) -> list[dict]:
    """Spread ``cap`` flights across the 24 departure hours, then across origins."""
    if cap <= 0 or not rows:
        return []
    if len(rows) <= cap:
        return list(rows)
    buckets: dict[int, list[dict]] = {hour: [] for hour in range(24)}
    for row in rows:
        buckets[_departure_hour(int(row["_dep"]))].append(row)
    for hour in range(24):
        buckets[hour].sort(
            key=lambda item: (
                str(item.get("origin_iata") or ""),
                str(item.get("flight_number") or ""),
                int(item["_seq"]),
            )
        )
    present = [hour for hour in range(24) if buckets[hour]]
    counts = {hour: len(buckets[hour]) for hour in present}
    alloc = {hour: 0 for hour in present}
    if cap >= len(present):
        for hour in present:
            alloc[hour] = 1
        left = cap - len(present)
    else:
        left = cap
    total = sum(counts.values())
    if left > 0 and total > 0:
        raw = {hour: counts[hour] / total * left for hour in present}
        floors = {hour: int(raw[hour]) for hour in present}
        for hour in present:
            alloc[hour] += floors[hour]
        remainder = left - sum(floors.values())
        order = sorted(
            present,
            key=lambda hour: (raw[hour] - floors[hour], counts[hour], -hour),
            reverse=True,
        )
        for hour in order:
            if remainder <= 0:
                break
            if alloc[hour] < counts[hour]:
                alloc[hour] += 1
                remainder -= 1
    for hour in present:
        alloc[hour] = min(alloc[hour], counts[hour])
    chosen: list[dict] = []
    seen: set[int] = set()
    for hour in present:
        for row in _round_robin(buckets[hour], alloc[hour]):
            chosen.append(row)
            seen.add(int(row["_seq"]))
    if len(chosen) < cap:
        for row in rows:
            seq = int(row["_seq"])
            if seq in seen:
                continue
            chosen.append(row)
            seen.add(seq)
            if len(chosen) >= cap:
                break
    chosen.sort(key=_flight_sort_key)
    return chosen[:cap]


def select_representative_flights(rows: list[dict], flight_date: str, cap: int = FLIGHT_CAP) -> list[dict]:
    """About ``cap`` flights, spread over the day. Cancelled, diverted, and rerouted are reserved first."""
    if cap < 1:
        raise ValueError(f"cap must be at least 1, got {cap}")
    prepared = _prepared(rows, flight_date)
    if len(prepared) <= cap:
        return prepared
    rare = [row for row in prepared if row["_status"] in RARE_STATUSES]
    common = [row for row in prepared if row["_status"] not in RARE_STATUSES]
    # Reserve at least an eighth for rare statuses, and give them any slots the
    # common flights cannot fill. A day that is mostly cancellations still
    # reaches the cap.
    rare_budget = min(len(rare), max(cap // 8, cap - len(common)))
    picked = _sample_by_hour(rare, rare_budget)
    picked.extend(_sample_by_hour(common, cap - len(picked)))
    picked.sort(key=_flight_sort_key)
    return picked[:cap]


def compact_flight(row: dict, flight_date: str) -> list:
    departure, arrival = flight_window(row, flight_date)
    return [
        str(row.get("flight_number") or ""),
        str(row.get("airline_iata") or ""),
        str(row.get("origin_iata") or ""),
        str(row.get("destination_iata") or ""),
        departure,
        arrival,
        as_int(row.get("delay_minutes")),
        status_code(row),
        str(row.get("aircraft_type") or ""),
    ]


def select_routes(
    rows: list[dict],
    *,
    per_origin: int = TOP_ROUTES_PER_ORIGIN,
    hard_cap: int = TOP_ROUTES_CAP,
) -> list[dict]:
    """Top routes per origin, then the busiest overall, capped.

    Keeping each origin's busiest route means a hub filter still has an arc
    when that airport is not in the global top ten.
    """
    if per_origin < 1:
        raise ValueError(f"per_origin must be at least 1, got {per_origin}")
    merged: dict[tuple[str, str], dict] = {}
    for row in rows:
        origin = str(row.get("origin") or row.get("origin_iata") or "")
        dest = str(row.get("dest") or row.get("destination_iata") or "")
        if not origin or not dest or origin == dest:
            continue
        key = (origin, dest)
        item = merged.get(key)
        if item is None:
            merged[key] = {
                "origin": origin,
                "dest": dest,
                "flights": as_int(row.get("flights")),
                "passengers": as_int(row.get("passengers")),
                "boarded": as_int(row.get("boarded")),
            }
        else:
            item["flights"] += as_int(row.get("flights"))
            item["passengers"] += as_int(row.get("passengers"))
            item["boarded"] += as_int(row.get("boarded"))
    by_origin: dict[str, list[dict]] = defaultdict(list)
    for item in merged.values():
        by_origin[item["origin"]].append(item)
    picked: dict[tuple[str, str], dict] = {}
    for group in by_origin.values():
        group.sort(key=lambda item: (-item["flights"], -item["passengers"], item["dest"]))
        for item in group[:per_origin]:
            picked[(item["origin"], item["dest"])] = item
    ranked = sorted(picked.values(), key=_route_sort_key)
    if len(ranked) <= hard_cap:
        return ranked
    kept = {}
    for _origin, group in by_origin.items():
        best = group[0]
        kept[(best["origin"], best["dest"])] = best
    if len(kept) > hard_cap:
        trimmed = sorted(kept.values(), key=_route_sort_key)[:hard_cap]
        return trimmed
    for item in ranked:
        kept[(item["origin"], item["dest"])] = item
        if len(kept) >= hard_cap:
            break
    return sorted(kept.values(), key=_route_sort_key)


def _route_sort_key(item: dict) -> tuple:
    return (-item["flights"], -item["passengers"], item["origin"], item["dest"])


def normalize_ops(rows: list[dict]) -> list[dict]:
    cleaned = []
    for row in rows:
        airport = str(row.get("airport_iata") or "")
        if not airport:
            continue
        cleaned.append(
            {
                "airport_iata": airport,
                "departures": as_int(row.get("departures")),
                "arrivals": as_int(row.get("arrivals")),
                "cancellations": as_int(row.get("cancellations")),
                "avg_departure_delay_minutes": round(as_float(row.get("avg_departure_delay_minutes")), 2),
            }
        )
    cleaned.sort(key=lambda item: item["airport_iata"])
    return cleaned


def derive_ops(facts: list[dict]) -> list[dict]:
    """Same grain as gold airport_daily_ops, used only when that table has no rows for the day."""
    departures: dict[str, list[dict]] = defaultdict(list)
    arrivals: dict[str, int] = defaultdict(int)
    for row in facts:
        origin = str(row.get("origin_iata") or "")
        if origin:
            departures[origin].append(row)
        if status_code(row) != STATUS_CANCELLED:
            destination = str(row.get("destination_iata") or "")
            if destination:
                arrivals[destination] += 1
    ops = []
    for airport in sorted(set(departures) | set(arrivals)):
        left = departures.get(airport, [])
        delay_sum = sum(as_int(row.get("delay_minutes")) for row in left)
        ops.append(
            {
                "airport_iata": airport,
                "departures": len(left),
                "arrivals": arrivals.get(airport, 0),
                "cancellations": sum(1 for row in left if status_code(row) == STATUS_CANCELLED),
                "avg_departure_delay_minutes": round(delay_sum / len(left), 2) if left else 0.0,
            }
        )
    return ops


def busiest_hub(ops: list[dict]) -> str | None:
    if not ops:
        return None
    best = max(ops, key=lambda row: (row["departures"],))
    # max() keeps the first maximum. Callers pass ops sorted by IATA, so a
    # tie goes to the earlier code.
    return str(best["airport_iata"])


def _ratio(part: float, whole: float, places: int) -> float:
    if not whole:
        return 0.0
    return round(part / whole, places)


def build_day_document(
    flight_date: str,
    facts: list[dict],
    ops: list[dict],
    od_rows: list[dict],
    *,
    flight_cap: int = FLIGHT_CAP,
) -> dict:
    if not in_horizon(flight_date):
        raise ValueError(f"{flight_date} is outside {HORIZON_START.isoformat()}..{HORIZON_END.isoformat()}")
    airport_ops = normalize_ops(ops) if ops else derive_ops(facts)
    delay_sum = sum(as_int(row.get("delay_minutes")) for row in facts)
    cancellations = sum(1 for row in facts if status_code(row) == STATUS_CANCELLED)
    passengers = sum(as_int(row.get("passengers")) for row in od_rows)
    boarded = sum(as_int(row.get("boarded")) for row in od_rows)
    sample = select_representative_flights(facts, flight_date, flight_cap)
    return {
        "flight_date": flight_date,
        "kpis": {
            "flights": len(facts),
            "passengers": passengers,
            "boarded": boarded,
            "avg_delay_minutes": _ratio(delay_sum, len(facts), 2),
            "cancellations": cancellations,
            "cancellation_rate": _ratio(cancellations, len(facts), 4),
            "busiest_hub": busiest_hub(airport_ops),
        },
        "airport_ops": airport_ops,
        "routes": select_routes(od_rows),
        "flights": [compact_flight(row, flight_date) for row in sample],
    }


def empty_rollup() -> dict:
    return {
        "departures": defaultdict(int),
        "arrivals": defaultdict(int),
        "delay_sum": defaultdict(int),
        "flights": 0,
        "passengers": 0,
        "boarded": 0,
        "delay_sum_all": 0,
        "cancelled": 0,
    }


def add_day_to_rollup(rollup: dict, facts: list[dict], od_rows: list[dict]) -> None:
    for row in facts:
        rollup["flights"] += 1
        delay = as_int(row.get("delay_minutes"))
        rollup["delay_sum_all"] += delay
        origin = str(row.get("origin_iata") or "")
        if origin:
            rollup["departures"][origin] += 1
            rollup["delay_sum"][origin] += delay
        if status_code(row) == STATUS_CANCELLED:
            rollup["cancelled"] += 1
        else:
            destination = str(row.get("destination_iata") or "")
            if destination:
                rollup["arrivals"][destination] += 1
    for row in od_rows:
        rollup["passengers"] += as_int(row.get("passengers"))
        rollup["boarded"] += as_int(row.get("boarded"))


def build_airports_document(airports: list[dict], rollup: dict) -> list[dict]:
    rows = []
    seen: set[str] = set()
    for airport in airports:
        iata = str(airport.get("iata") or "").strip().upper()
        if len(iata) != 3 or iata in seen:
            continue
        raw_lat = airport.get("lat", airport.get("latitude"))
        raw_lon = airport.get("lon", airport.get("longitude"))
        if raw_lat is None or raw_lon is None or raw_lat == "" or raw_lon == "":
            continue
        try:
            lat = round(float(raw_lat), 4)
            lon = round(float(raw_lon), 4)
        except (TypeError, ValueError):
            continue
        if lat != lat or lon != lon or abs(lat) > 90 or abs(lon) > 180:
            continue
        departures = int(rollup["departures"].get(iata, 0))
        delay_sum = int(rollup["delay_sum"].get(iata, 0))
        seen.add(iata)
        rows.append(
            {
                "iata": iata,
                "name": str(airport.get("name") or iata),
                "city": str(airport.get("city") or ""),
                "lat": lat,
                "lon": lon,
                "total_departures": departures,
                "total_arrivals": int(rollup["arrivals"].get(iata, 0)),
                "avg_delay_minutes": round(delay_sum / departures, 2) if departures else 0.0,
            }
        )
    rows.sort(key=lambda item: item["iata"])
    return rows


def build_manifest(dates: list[str], rollup: dict, airport_count: int, exported_at_utc: str) -> dict:
    flights = int(rollup["flights"])
    ordered = sorted(day for day in dates if in_horizon(day))
    return {
        "flight_dates": ordered,
        "summary": {
            "total_flights": flights,
            "total_passengers": int(rollup["passengers"]),
            "total_boarded": int(rollup["boarded"]),
            "avg_delay_minutes": _ratio(rollup["delay_sum_all"], flights, 2),
            "cancellation_rate": _ratio(rollup["cancelled"], flights, 4),
            "airport_count": airport_count,
        },
        "exported_at_utc": exported_at_utc,
    }


def dumps(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def encoded_size(payload: object) -> int:
    return len(dumps(payload).encode("utf-8"))


def shrink_day(document: dict, max_bytes: int = MAX_DAY_BYTES) -> dict:
    """Drop the quietest routes, then the latest flights, if a day exceeds the cap.

    A 1,500-flight day is about 100 to 200 KB. This is a backstop, not the sampler.
    """
    document = {
        "flight_date": document["flight_date"],
        "kpis": document["kpis"],
        "airport_ops": list(document["airport_ops"]),
        "routes": list(document["routes"]),
        "flights": list(document["flights"]),
    }
    while encoded_size(document) > max_bytes and document["routes"]:
        document["routes"].pop()
    while encoded_size(document) > max_bytes and len(document["flights"]) > 100:
        document["flights"].pop()
    size = encoded_size(document)
    if size > max_bytes:
        raise ValueError(f"{document['flight_date']} is {size} bytes, above {max_bytes}")
    return document


def consume_day(
    rollup: dict,
    dates: list[str],
    flight_date: str,
    facts: list[dict],
    ops: list[dict],
    od_rows: list[dict],
    *,
    flight_cap: int = FLIGHT_CAP,
) -> dict:
    document = shrink_day(build_day_document(flight_date, facts, ops, od_rows, flight_cap=flight_cap))
    add_day_to_rollup(rollup, facts, od_rows)
    dates.append(flight_date)
    return document


def finish_export(rollup: dict, dates: list[str], airports: list[dict], exported_at_utc: str) -> tuple[list[dict], dict]:
    airport_document = build_airports_document(airports, rollup)
    manifest = build_manifest(dates, rollup, len(airport_document), exported_at_utc)
    return airport_document, manifest


def assemble_export(
    airports: list[dict],
    facts_by_date: dict[str, list[dict]],
    ops_by_date: dict[str, list[dict]],
    od_by_date: dict[str, list[dict]],
    *,
    exported_at_utc: str,
    flight_cap: int = FLIGHT_CAP,
) -> dict[str, object]:
    """Every JSON document, keyed by the S3 key. The Glue job writes the same helpers one day at a time."""
    rollup = empty_rollup()
    dates: list[str] = []
    documents: dict[str, object] = {}
    days = sorted(set(facts_by_date) | set(ops_by_date) | set(od_by_date))
    for day in days:
        if not in_horizon(day):
            continue
        documents[f"data/days/{day}.json"] = consume_day(
            rollup,
            dates,
            day,
            facts_by_date.get(day, []),
            ops_by_date.get(day, []),
            od_by_date.get(day, []),
            flight_cap=flight_cap,
        )
    airport_document, manifest = finish_export(rollup, dates, airports, exported_at_utc)
    documents["data/airports.json"] = airport_document
    documents["data/manifest.json"] = manifest
    return documents


def utc_now_text() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def object_key(*parts: str) -> str:
    key = "/".join(part.strip("/") for part in parts if part != "")
    if not key.startswith("data/") or ".." in key.split("/"):
        raise ValueError(f"refusing key outside data/: {key!r}")
    return key


def assert_bucket_name(name: str, label: str) -> str:
    if not BUCKET_RE.fullmatch(name or ""):
        raise ValueError(f"{label} is not an S3 bucket name: {name!r}")
    return name


def lake_uris(bucket: str) -> dict[str, str]:
    root = f"s3://{assert_bucket_name(bucket, 'lake_bucket')}"
    return {
        "airports": f"{root}/raw/airports/reference/airports/",
        "facts": f"{root}/gold/airports/flight_facts/",
        "ops": f"{root}/gold/airports/airport_daily_ops/",
        "od": f"{root}/gold/airports/od_matrix/",
    }


def parse_job_args(argv: list[str]) -> dict[str, str]:
    """Read ``--lake_bucket`` and ``--map_bucket``. Glue passes many other flags; they are ignored."""
    values = {"lake_bucket": LAKE_BUCKET, "map_bucket": MAP_BUCKET}
    index = 0
    while index < len(argv):
        token = argv[index]
        if token.startswith("--") and index + 1 < len(argv) and not argv[index + 1].startswith("--"):
            key = token[2:].replace("-", "_")
            if key in values:
                values[key] = argv[index + 1]
            index += 2
            continue
        index += 1
    assert_bucket_name(values["lake_bucket"], "lake_bucket")
    assert_bucket_name(values["map_bucket"], "map_bucket")
    return values


def _plain_row(row: dict) -> dict:
    return {str(key): value for key, value in row.items()}


def run_job(argv: list[str] | None = None) -> None:
    """Glue entry. Imports Spark and boto3 here so unit tests never load them."""
    import sys

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    args = parse_job_args(sys.argv[1:] if argv is None else argv)
    uris = lake_uris(args["lake_bucket"])
    map_bucket = args["map_bucket"]
    spark = SparkSession.builder.appName("airports-map-export").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    airport_schema = StructType(
        [
            StructField("iata", StringType(), True),
            StructField("name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("latitude", StringType(), True),
            StructField("longitude", StringType(), True),
        ]
    )
    airports = [
        _plain_row(row.asDict())
        for row in spark.read.schema(airport_schema).json(uris["airports"]).collect()
    ]
    facts = spark.read.parquet(uris["facts"])
    ops_rows = [_plain_row(row.asDict()) for row in spark.read.parquet(uris["ops"]).collect()]
    od_rows = [_plain_row(row.asDict()) for row in spark.read.parquet(uris["od"]).collect()]
    ops_by_date: dict[str, list[dict]] = defaultdict(list)
    od_by_date: dict[str, list[dict]] = defaultdict(list)
    for row in ops_rows:
        ops_by_date[as_date_text(row.get("flight_date"))].append(row)
    for row in od_rows:
        od_by_date[as_date_text(row.get("flight_date"))].append(row)
    fact_dates = {
        as_date_text(row.flight_date)
        for row in facts.select("flight_date").distinct().collect()
        if row.flight_date is not None
    }
    dates = sorted(day for day in (fact_dates | set(ops_by_date) | set(od_by_date)) if in_horizon(day))
    print(f"map export dates={len(dates)} airports={len(airports)} lake={args['lake_bucket']}")
    rollup = empty_rollup()
    written: list[str] = []
    columns = [
        "flight_date",
        "flight_id",
        "flight_number",
        "airline_iata",
        "aircraft_type",
        "origin_iata",
        "destination_iata",
        "scheduled_departure_at",
        "scheduled_arrival_at",
        "actual_departure_at",
        "actual_arrival_at",
        "delay_minutes",
        "status",
        "cancelled",
        "rerouted",
        "diverted",
    ]
    missing = [name for name in columns if name not in facts.columns]
    if missing:
        raise RuntimeError(f"flight_facts is missing columns: {', '.join(missing)}")
    for day in dates:
        day_facts = [
            _plain_row(row.asDict())
            for row in facts.select(*columns).where(F.col("flight_date") == day).collect()
        ]
        document = consume_day(
            rollup,
            written,
            day,
            day_facts,
            ops_by_date.get(day, []),
            od_by_date.get(day, []),
        )
        _put_json(map_bucket, f"data/days/{day}.json", document)
        print(
            f"wrote data/days/{day}.json flights={document['kpis']['flights']} "
            f"animated={len(document['flights'])} bytes={encoded_size(document)}"
        )
        del day_facts
    airport_document, manifest = finish_export(rollup, written, airports, utc_now_text())
    _put_json(map_bucket, "data/airports.json", airport_document)
    _put_json(map_bucket, "data/manifest.json", manifest)
    print(
        f"wrote manifest dates={len(manifest['flight_dates'])} "
        f"flights={manifest['summary']['total_flights']} "
        f"airports={manifest['summary']['airport_count']}"
    )
    spark.stop()


def _put_json(bucket: str, key: str, payload: object) -> None:
    import boto3

    safe_key = object_key(key)
    body = dumps(payload).encode("utf-8")
    boto3.client("s3").put_object(
        Bucket=bucket,
        Key=safe_key,
        Body=body,
        ContentType="application/json; charset=utf-8",
        CacheControl="public, max-age=60",
    )


def main() -> None:
    run_job()


if __name__ == "__main__":
    main()
