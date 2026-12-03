"""Spark runner for the airport gold tables.

Row rules live in ``airports_gold``. This file reads NDJSON with an explicit
schema, collapses events with those rules, and joins in Spark. ``skew_mode``
``aqe`` leaves Adaptive Query Execution skew joins on. ``salt`` turns that
off and replicates the flight side of the passenger join across 16 buckets.

Glue ships this module and ``airports_gold`` in the library zip. Workers
import them by those names, not from ``__main__``.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

try:
    from pipelines import airports_gold as rules
except ImportError:
    import airports_gold as rules

FLIGHT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("occurred_at", StringType(), False),
        StructField("flight_id", StringType(), False),
        StructField("flight_number", StringType(), False),
        StructField("airline_iata", StringType(), False),
        StructField("tail_number", StringType(), False),
        StructField("aircraft_type", StringType(), False),
        StructField("origin_iata", StringType(), False),
        StructField("destination_iata", StringType(), False),
        StructField("scheduled_departure_at", StringType(), False),
        StructField("scheduled_arrival_at", StringType(), False),
        StructField("delay_minutes", IntegerType(), False),
        StructField("delay_reason", StringType(), True),
        StructField("status", StringType(), False),
    ]
)
PASSENGER_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("passenger_id", StringType(), False),
        StructField("passenger_name", StringType(), False),
        StructField("flight_id", StringType(), False),
        StructField("airline_iata", StringType(), False),
        StructField("origin_iata", StringType(), False),
        StructField("destination_iata", StringType(), False),
        StructField("bags", IntegerType(), False),
        StructField("seat", StringType(), True),
    ]
)
FUEL_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("flight_id", StringType(), False),
        StructField("origin_iata", StringType(), False),
        StructField("destination_iata", StringType(), False),
        StructField("planned_fuel_kg", StringType(), False),
        StructField("uplift_kg", StringType(), False),
    ]
)
WEATHER_SCHEMA = StructType(
    [
        StructField("airport_iata", StringType(), False),
        StructField("observed_at", StringType(), False),
        StructField("wind_speed_kt", IntegerType(), False),
        StructField("precip", StringType(), False),
        StructField("flight_category", StringType(), False),
        StructField("airport_closed", BooleanType(), False),
    ]
)
AIRPORT_SCHEMA = StructType(
    [
        StructField("iata", StringType(), False),
        StructField("city", StringType(), False),
    ]
)
AIRLINE_SCHEMA = StructType(
    [
        StructField("iata", StringType(), False),
        StructField("name", StringType(), False),
    ]
)
AIRCRAFT_SCHEMA = StructType(
    [
        StructField("tail_number", StringType(), False),
        StructField("seats", IntegerType(), False),
    ]
)
AIRCRAFT_TYPE_SCHEMA = StructType(
    [
        StructField("icao", StringType(), False),
        StructField("name", StringType(), False),
    ]
)

TABLE_FIELDS = rules.TABLE_FIELDS


def _rules():
    return rules


def apply_conf(spark: SparkSession, skew_mode: str) -> None:
    for key, value in rules.spark_conf(skew_mode).items():
        spark.conf.set(key, value)


def read_ndjson(spark: SparkSession, path: str | list[str], schema: StructType) -> DataFrame:
    """Read uncompressed NDJSON. The schema is explicit so Spark does not guess.

    ``path`` is one directory or a list of directories. A comma-joined string
    is one illegal key, so this refuses it.
    """
    paths = [path] if isinstance(path, str) else list(path)
    if not paths:
        raise ValueError("json read needs at least one path")
    for item in paths:
        if "," in item:
            raise ValueError(f"refusing a comma-joined json path: {item[:120]}")
    return spark.read.schema(schema).option("mode", "FAILFAST").json(paths)


def _collapse_frame(frame: DataFrame, key, collapse, schema: StructType) -> DataFrame:
    """Group rows in Spark and collapse each group with a pure function."""
    spark = frame.sparkSession
    grouped = frame.rdd.map(lambda row: (key(row.asDict(recursive=True)), row.asDict(recursive=True))).groupByKey()
    tuples = grouped.map(lambda item: _tuple_from(collapse(list(item[1])), schema))
    return spark.createDataFrame(tuples, schema)


def _tuple_from(row: dict, schema: StructType) -> tuple:
    values = []
    for field in schema.fields:
        value = row.get(field.name)
        if isinstance(field.dataType, DoubleType) and value is not None:
            value = float(value)
        if isinstance(field.dataType, IntegerType) and value is not None:
            value = int(value)
        if isinstance(field.dataType, LongType) and value is not None:
            value = int(value)
        values.append(value)
    return tuple(values)


def _schema(names: list[str], types: dict[str, object]) -> StructType:
    return StructType([StructField(name, types[name], True) for name in names])


_FLIGHT_OUT = _schema(
    TABLE_FIELDS["flight_facts"],
    {
        "flight_id": StringType(),
        "flight_number": StringType(),
        "airline_iata": StringType(),
        "tail_number": StringType(),
        "aircraft_type": StringType(),
        "origin_iata": StringType(),
        "destination_iata": StringType(),
        "scheduled_departure_at": StringType(),
        "scheduled_arrival_at": StringType(),
        "actual_departure_at": StringType(),
        "actual_arrival_at": StringType(),
        "delay_minutes": IntegerType(),
        "delay_reason": StringType(),
        "status": StringType(),
        "cancelled": BooleanType(),
        "rerouted": BooleanType(),
        "diverted": BooleanType(),
        "flight_date": StringType(),
    },
)
_PAX_COLLAPSE = StructType(
    [
        StructField("passenger_id", StringType(), True),
        StructField("passenger_name", StringType(), True),
        StructField("flight_id", StringType(), True),
        StructField("airline_iata", StringType(), True),
        StructField("origin_iata", StringType(), True),
        StructField("destination_iata", StringType(), True),
        StructField("checked_in", BooleanType(), True),
        StructField("bag_dropped", BooleanType(), True),
        StructField("boarded", BooleanType(), True),
        StructField("no_show", BooleanType(), True),
        StructField("bags", IntegerType(), True),
        StructField("seat", StringType(), True),
    ]
)
_FUEL_COLLAPSE = StructType(
    [
        StructField("flight_id", StringType(), True),
        StructField("origin_iata", StringType(), True),
        StructField("destination_iata", StringType(), True),
        StructField("planned_fuel_kg", DoubleType(), True),
        StructField("uplift_kg", DoubleType(), True),
    ]
)


def collapse_flight_frame(frame: DataFrame) -> DataFrame:
    return _collapse_frame(
        frame,
        lambda record: record["flight_id"],
        rules.collapse_flight,
        _FLIGHT_OUT,
    )


def collapse_passenger_frame(frame: DataFrame) -> DataFrame:
    return _collapse_frame(
        frame,
        lambda record: (record["passenger_id"], record["flight_id"]),
        rules.collapse_passenger,
        _PAX_COLLAPSE,
    )


def collapse_fuel_frame(frame: DataFrame) -> DataFrame:
    return _collapse_frame(
        frame,
        lambda record: record["flight_id"],
        lambda group: rules.collapse_fuel(group)[0],
        _FUEL_COLLAPSE,
    )


def join_passengers(passengers: DataFrame, flights: DataFrame, skew_mode: str) -> DataFrame:
    """Passenger side is large. Flights are the side that gets salted.

    AQE mode joins on ``flight_id`` and lets Spark split a hot key. Salt mode
    copies each flight into 16 buckets and picks one bucket per passenger, so
    one flight id cannot land in a single task.
    """
    buckets = rules.salt_buckets(skew_mode)
    if buckets == 0:
        return passengers.join(flights, "flight_id", "inner")
    spark = passengers.sparkSession
    salts = spark.range(buckets).withColumnRenamed("id", "_salt")
    flights_salted = flights.crossJoin(F.broadcast(salts))
    passengers_salted = passengers.withColumn("_salt", (F.rand() * buckets).cast("int"))
    return passengers_salted.join(flights_salted, ["flight_id", "_salt"], "inner").drop("_salt")


def write_table(frame: DataFrame, destination: str) -> None:
    """Overwrite only the ``flight_date`` partitions present in ``frame``."""
    if frame.limit(1).count() == 0:
        print(f"Wrote 0 rows to {destination}")
        return
    (
        frame.write.mode("overwrite")
        .option("compression", "snappy")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("flight_date")
        .parquet(destination)
    )


def build_frames(
    spark: SparkSession,
    *,
    flights: DataFrame,
    passengers: DataFrame,
    fuel: DataFrame,
    weather: DataFrame,
    airports: DataFrame,
    aircraft: DataFrame,
    aircraft_types: DataFrame,
    airlines: DataFrame,
    dates: list[str],
    skew_mode: str,
) -> dict[str, DataFrame]:
    """Build the six gold tables. ``skew_mode`` changes the plan, not the keys."""
    apply_conf(spark, skew_mode)
    wanted = set(dates)
    facts = collapse_flight_frame(flights).filter(F.col("flight_date").isin(wanted))
    facts.cache()
    pax = collapse_passenger_frame(passengers)
    fuel_rows = collapse_fuel_frame(fuel)
    weather_hour = weather.withColumn("hour_key", F.substring("observed_at", 1, 13))
    fact_hour = facts.withColumn("hour_key", F.substring("scheduled_departure_at", 1, 13))

    flight_side = facts.select(
        "flight_id",
        "airline_iata",
        "origin_iata",
        "destination_iata",
        "aircraft_type",
        "tail_number",
        "flight_date",
    )
    passenger_side = pax.select(
        "passenger_id",
        "passenger_name",
        "flight_id",
        "checked_in",
        "bag_dropped",
        "boarded",
        "no_show",
        "bags",
        "seat",
    )
    joined = join_passengers(passenger_side, flight_side, skew_mode)
    origin = airports.select(F.col("iata").alias("origin_iata"), F.col("city").alias("origin_city"))
    destination = airports.select(
        F.col("iata").alias("destination_iata"),
        F.col("city").alias("destination_city"),
    )
    journeys = (
        joined.join(F.broadcast(origin), "origin_iata", "left")
        .join(F.broadcast(destination), "destination_iata", "left")
        .join(
            F.broadcast(airlines.withColumnRenamed("iata", "airline_iata").withColumnRenamed("name", "airline_name")),
            "airline_iata",
            "left",
        )
        .join(F.broadcast(aircraft), "tail_number", "left")
        .join(
            F.broadcast(
                aircraft_types.withColumnRenamed("icao", "aircraft_type").withColumnRenamed("name", "aircraft_type_name")
            ),
            "aircraft_type",
            "left",
        )
        .select(*TABLE_FIELDS["pax_journeys"])
    )

    impact = (
        fact_hour.join(
            F.broadcast(weather_hour),
            (fact_hour["origin_iata"] == weather_hour["airport_iata"])
            & (fact_hour["hour_key"] == weather_hour["hour_key"]),
            "left",
        )
        .select(
            fact_hour["flight_id"],
            fact_hour["origin_iata"],
            fact_hour["destination_iata"],
            fact_hour["scheduled_departure_at"],
            fact_hour["delay_minutes"],
            fact_hour["status"],
            weather_hour["flight_category"],
            weather_hour["precip"],
            weather_hour["wind_speed_kt"],
            weather_hour["airport_closed"],
            (fact_hour["delay_minutes"] > 0).alias("delayed"),
            fact_hour["flight_date"],
        )
    )

    fuel_joined = fuel_rows.select("flight_id", "planned_fuel_kg", "uplift_kg").join(
        facts.select("flight_id", "flight_date", "origin_iata", "destination_iata"),
        "flight_id",
        "inner",
    )
    fuel_by_route = fuel_joined.groupBy("flight_date", "origin_iata", "destination_iata").agg(
        F.count("*").cast("long").alias("flights"),
        F.round(F.sum("planned_fuel_kg"), 2).alias("planned_fuel_kg"),
        F.round(F.sum("uplift_kg"), 2).alias("uplift_kg"),
    )

    departures = facts.groupBy("flight_date", F.col("origin_iata").alias("airport_iata")).agg(
        F.count("*").cast("long").alias("departures"),
        F.sum(F.when(F.col("cancelled"), 1).otherwise(0)).cast("long").alias("cancellations"),
        F.round(F.avg("delay_minutes"), 2).alias("avg_departure_delay_minutes"),
    )
    arrivals = (
        facts.filter(~F.col("cancelled"))
        .groupBy("flight_date", F.col("destination_iata").alias("airport_iata"))
        .agg(F.count("*").cast("long").alias("arrivals"))
    )
    ops = (
        departures.join(arrivals, ["flight_date", "airport_iata"], "full")
        .na.fill(0, ["departures", "arrivals", "cancellations", "avg_departure_delay_minutes"])
        .select("airport_iata", "departures", "arrivals", "cancellations", "avg_departure_delay_minutes", "flight_date")
    )

    boarded = journeys.filter(F.col("boarded") & ~F.col("no_show"))
    passenger_counts = journeys.groupBy("flight_date", "origin_iata", "destination_iata").agg(
        F.count("*").cast("long").alias("passengers")
    )
    boarded_counts = boarded.groupBy("flight_date", "origin_iata", "destination_iata").agg(
        F.count("*").cast("long").alias("boarded")
    )
    flight_counts = facts.groupBy("flight_date", "origin_iata", "destination_iata").agg(
        F.count("*").cast("long").alias("flights")
    )
    matrix = (
        flight_counts.join(passenger_counts, ["flight_date", "origin_iata", "destination_iata"], "full")
        .join(boarded_counts, ["flight_date", "origin_iata", "destination_iata"], "full")
        .na.fill(0, ["flights", "passengers", "boarded"])
        .select("origin_iata", "destination_iata", "flights", "passengers", "boarded", "flight_date")
    )

    return {
        "flight_facts": facts.select(*TABLE_FIELDS["flight_facts"]),
        "pax_journeys": journeys,
        "weather_impact": impact,
        "fuel_by_route": fuel_by_route.select(*TABLE_FIELDS["fuel_by_route"]),
        "airport_daily_ops": ops,
        "od_matrix": matrix,
    }


def transform(
    spark: SparkSession,
    raw_root: str,
    gold_root: str,
    start_date: str,
    days: str,
    skew_mode: str,
) -> dict[str, int]:
    """Read one date window from ``raw_root`` and overwrite those gold partitions."""
    dates = rules.operating_dates(start_date, days)
    apply_conf(spark, skew_mode)
    root = raw_root if raw_root.endswith("/") else raw_root + "/"
    gold = gold_root if gold_root.endswith("/") else gold_root + "/"
    flights = read_ndjson(spark, rules.event_paths(root, "flight_events", dates), FLIGHT_SCHEMA)
    passengers = read_ndjson(spark, rules.event_paths(root, "passenger_events", dates), PASSENGER_SCHEMA)
    fuel = read_ndjson(spark, rules.event_paths(root, "fuel_records", dates), FUEL_SCHEMA)
    weather = read_ndjson(spark, rules.event_paths(root, "weather_reports", dates), WEATHER_SCHEMA)
    airports = read_ndjson(spark, root + "reference/airports", AIRPORT_SCHEMA)
    aircraft = read_ndjson(spark, root + "reference/aircraft", AIRCRAFT_SCHEMA)
    aircraft_types = read_ndjson(spark, root + "reference/aircraft_types", AIRCRAFT_TYPE_SCHEMA)
    airlines = read_ndjson(spark, root + "reference/airlines", AIRLINE_SCHEMA)
    frames = build_frames(
        spark,
        flights=flights,
        passengers=passengers,
        fuel=fuel,
        weather=weather,
        airports=airports,
        aircraft=aircraft,
        aircraft_types=aircraft_types,
        airlines=airlines,
        dates=dates,
        skew_mode=skew_mode,
    )
    counts = {}
    for name in rules.TABLES:
        frame = frames[name]
        destination = f"{gold}{name}/"
        count = frame.count()
        counts[name] = count
        print(f"{name} rows={count} destination={destination} skew_mode={skew_mode}")
        if count:
            write_table(frame, destination)
    return counts


def run_job() -> None:
    """Glue entry. Local tests call ``transform`` and do not call this."""
    import sys

    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "raw_root", "gold_root", "start_date", "days", "skew_mode"],
    )
    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    job = Job(context)
    job.init(args["JOB_NAME"], args)
    transform(
        spark,
        args["raw_root"],
        args["gold_root"],
        args["start_date"],
        args["days"],
        args["skew_mode"],
    )
    job.commit()
