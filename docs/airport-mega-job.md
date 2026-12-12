# Airport gold Glue job

This page is how the landed airport files become six smaller tables you can query. The files are already in the lake. The raw Glue tables already exist. This job reads those files and writes Parquet. Merging the workflow does not start the job.

## The words

**AWS Glue** is a service that runs a program for you and then turns the computers off. A **Glue job** is that saved program. This one is `ecom-737334244495-dev-airports-mega-gold`. It is Glue 5.0, which runs Spark 3.5.

A **worker** is one computer Glue rents for the job. **G.1X** is the size used here. One G.1X worker is one **DPU** (data processing unit): 4 vCPUs and 16 GB of memory. The price in `eu-north-1` for this standard Spark job is **$0.44 per DPU-hour**. Glue counts the driver as one of the workers. Five workers means five DPUs, not four plus a free driver.

**Spark** is the engine that reads the files in parallel. **Adaptive Query Execution (AQE)** is Spark watching the run and fixing a bad plan while it is going. One of those fixes is splitting a **skewed** task: a task that got far more rows than the others.

**Skew** here is the hub pattern in the data. Atlanta has about 1,505 departures on a busy day. The quietest synthetic airport has about 60. A join or a count that groups by airport gives Atlanta a much bigger pile of rows than a small field. One Spark task then runs long while the others sit idle.

**Salt** is the other way to spread that pile. The job copies each flight into 16 numbered buckets and assigns each passenger one bucket at random. The join key becomes flight id plus bucket, so one flight cannot land in a single task. The rows that come out are the same. The work is just split differently.

**Parquet** is a columnar file format. **Snappy** is the compression used on those files. Athena reads much less data from Parquet than from the raw NDJSON, because it can skip columns and row groups.

**flight_date** is the UTC date on the flight's scheduled departure, `YYYY-MM-DD`. A passenger who checks in the evening before still belongs to that flight date. The output folders are `flight_date=YYYY-MM-DD/`.

**Partition projection** is Athena inventing those folder names from the `flight_date` filter in your SQL. You do not register a partition by hand, and there is no crawler. The projected range is `2026-04-01,NOW+1DAY`, so a day that landed this morning is queryable before any catalog edit. A query with `WHERE flight_date = '2026-04-01'` reads that one day.

The raw landing and the raw tables are in [airport-landing.md](airport-landing.md) and [airport-mega-dataset.md](airport-mega-dataset.md).

## What the job writes

Everything lands under `s3://ecom-737334244495-dev-lake/gold/airports/<table>/flight_date=YYYY-MM-DD/`. The Glue database is `ecom_737334244495_dev`. The tables are created by Terraform, not by a crawler.

| Table | One row is | What it joined |
| --- | --- | --- |
| `gold_airport_flight_facts` | one flight | flight events collapsed to the latest status, delay, and destination |
| `gold_airport_pax_journeys` | one passenger on one flight | passenger events, then the flight, the airline name, both airport cities, the tail's seats, and the aircraft type name |
| `gold_airport_weather_impact` | one flight | the flight plus the origin weather report for the departure hour. Weather is small, so Spark broadcasts it to every worker |
| `gold_airport_fuel_by_route` | one origin, destination, and date | the latest fuel figure for each flight, summed |
| `gold_airport_daily_ops` | one airport on one date | departures, arrivals of flights that were not cancelled, cancellations, average departure delay |
| `gold_airport_od_matrix` | one origin-destination pair on one date | flight count, passenger count, and a count of passengers who boarded and were not a no-show |

Every table is partitioned by `flight_date` (string, `yyyy-MM-dd`). That column is not inside the Parquet file. Athena still shows it. The columns below are the ones stored in the file. Types are the Glue types, which match the Parquet types: `int` is a 32-bit integer, `bigint` is a 64-bit integer, `double` is a decimal-ish floating number, `boolean` is true or false, `string` is text.

`gold_airport_flight_facts`: `flight_id`, `flight_number`, `airline_iata`, `tail_number`, `aircraft_type`, `origin_iata`, `destination_iata`, `scheduled_departure_at`, `scheduled_arrival_at`, `actual_departure_at`, `actual_arrival_at`, `delay_minutes` (int), `delay_reason`, `status`, `cancelled` (boolean), `rerouted` (boolean), `diverted` (boolean).

`gold_airport_pax_journeys`: `passenger_id`, `passenger_name`, `flight_id`, `airline_iata`, `airline_name`, `origin_iata`, `origin_city`, `destination_iata`, `destination_city`, `aircraft_type`, `aircraft_type_name`, `tail_number`, `seats` (int), `checked_in` (boolean), `bag_dropped` (boolean), `boarded` (boolean), `no_show` (boolean), `bags` (int), `seat`. Here `boarded` is true or false for that one passenger.

`gold_airport_weather_impact`: `flight_id`, `origin_iata`, `destination_iata`, `scheduled_departure_at`, `delay_minutes` (int), `status`, `flight_category`, `precip`, `wind_speed_kt` (int), `airport_closed` (boolean), `delayed` (boolean).

`gold_airport_fuel_by_route`: `origin_iata`, `destination_iata`, `flights` (bigint), `planned_fuel_kg` (double), `uplift_kg` (double).

`gold_airport_daily_ops`: `airport_iata`, `departures` (bigint), `arrivals` (bigint), `cancellations` (bigint), `avg_departure_delay_minutes` (double).

`gold_airport_od_matrix`: `origin_iata`, `destination_iata`, `flights` (bigint), `passengers` (bigint), `boarded` (bigint). Here `boarded` is how many passengers boarded, not a true/false flag.

A second run of the same dates replaces those `flight_date` folders and leaves every other date alone. That is dynamic partition overwrite. The job does not delete a date you did not ask it to rebuild.

The job reads the NDJSON by path, with the column types written in the program. It does not ask the Glue catalog what the raw files look like. The catalog is what Athena uses afterwards. Each day is a separate directory, `raw/airports/<stream>/dt=YYYY-MM-DD/`. A 60-day run passes those 60 directories as a list. It does not glue them into one comma-separated path, because S3 rejects a key longer than 1024 bytes with HTTP 400.

## How big the output is

These are estimates from the landed counts, not a promise of the exact byte size.

| Run | Rough output |
| --- | --- |
| 1 day | about 20,000 flights and about 500,000 passenger journeys. Parquet for that day is a few hundred MB, mostly the passenger table. |
| 60 days | about 1.2 million flights and about 30 million passenger journeys (the 75 million raw passenger events collapse to one row per person per flight). Parquet is a few GB, still mostly passengers. |

The other four tables are small next to the passenger table. One day of any of them is far under the 5 GiB Athena cap if you filter on `flight_date`.

## Skew modes

The job argument is `--skew_mode`. The default is `aqe`.

| Mode | What Spark does |
| --- | --- |
| `aqe` | Adaptive Query Execution is on, including skew join. Spark splits a hot key when a partition is about 5 times the median and at least 64 MB. |
| `salt` | Adaptive Query Execution stays on for combining tiny partitions, but skew join is turned off. The passenger-to-flight join uses 16 salt buckets instead. |

The row values do not change between the two modes. Run the same dates twice if you want to compare them. The second run overwrites the same folders.

To compare:

1. Start one run with `skew_mode` `aqe` and one with `salt`. Use the same `start_date`, `days`, and `workers`.
2. The start workflow prints `ExecutionTime` (seconds) and `DPUSeconds` (workers times seconds). The smaller `DPUSeconds` is the cheaper run.
3. In the Glue console, open the run and then **Spark UI**. On the SQL tab, an `aqe` plan shows an adaptive plan and, when a key was hot, a skew-join split. A `salt` plan shows the extra salt column on the join and does not show that skew-join split.

Dollar estimate: `DPUSeconds / 3600 * 0.44`. Five workers for ten minutes is about $0.37. Ten workers for 20 to 40 minutes, which is the range to expect for all 60 days, is about **$1.50 to $3**. Glue bills this meter with a one-minute minimum. The raw files you already stored are a separate S3 charge, described on the landing page.

## How to run it

Do the 1-day test before the 60-day run.

1. Apply the job once. Actions → **Dev airports Glue job** → Run workflow. Branch `main`. Confirm `apply-dev-airports-glue-job`. This creates the job, its role, the script objects, and the six gold tables. It does not read the 29 GB.
2. Run one day. Actions → **Dev airports Glue job run** → Run workflow. Branch `main`. Confirm `start-dev-airports-glue`.
   - `start_date`: `2026-04-01`
   - `days`: `1`
   - `skew_mode`: `aqe`
   - `workers`: `5`
3. The workflow waits until Glue finishes, prints the state, `ExecutionTime`, and `DPUSeconds`, and fails the GitHub job if the Glue state is not `SUCCEEDED`. The Glue timeout is 60 minutes. The GitHub job waits up to 75.
4. Check Athena (next section). If that looks right, run 60 days: same button, `days` `60`, `workers` `10`, `skew_mode` `aqe`. Ten workers is the size for the full run. You can pass `10` on this start button without editing Terraform. The saved job default stays 5 until you change `airport_glue_workers` in `infra/envs/dev/terraform.tfvars` and apply again.

The role can list `raw`, `raw/`, `raw/airports`, `raw/airports/`, `gold`, `gold/`, `glue-temp`, and `glue-temp/`, because Glue 5 lists those parents before it reads or writes. It can read `raw/airports/*` and the script. It can write only `gold/airports/` and `glue-temp/airports/`. It cannot write the order files.

## Athena checks

Use workgroup `ecom-737334244495-dev-airports`. The orders workgroup is still capped at 10 MiB. Database `ecom_737334244495_dev`. Region Europe (Stockholm).

One day, one table:

```sql
SELECT flight_date, count(*) AS flights
FROM gold_airport_flight_facts
WHERE flight_date = '2026-04-01';
```

Expect about 20,000 flights. The `flight_date` filter is what makes Athena open only that folder.

Passengers that day, which is the big table but still one day:

```sql
SELECT flight_date, count(*) AS passengers
FROM gold_airport_pax_journeys
WHERE flight_date = '2026-04-01';
```

Hub skew, still one day, still a small scan because the flight table is narrow:

```sql
SELECT origin_iata, count(*) AS departures
FROM gold_airport_flight_facts
WHERE flight_date = '2026-04-01'
GROUP BY origin_iata
ORDER BY departures DESC
LIMIT 5;
```

Atlanta should be at the top, near 1,500 departures.

Busiest origin-destination pairs that day. `boarded` on this table is a count:

```sql
SELECT origin_iata, destination_iata, flights, passengers, boarded
FROM gold_airport_od_matrix
WHERE flight_date = '2026-04-01'
ORDER BY boarded DESC
LIMIT 5;
```

Weather on delayed flights:

```sql
SELECT flight_category, count(*) AS flights
FROM gold_airport_weather_impact
WHERE flight_date = '2026-04-01' AND delayed
GROUP BY flight_category;
```

Do not run `SELECT count(*) FROM gold_airport_pax_journeys` with no `flight_date` filter once all 60 days are loaded. That reads every passenger file and can pass the 5 GiB cap. Keep a `flight_date` filter, or a short `BETWEEN` of a few days.

## Cost of leaving the files

`gold/airports/` is not under `raw/airports/`, so the 30-day expiry on the raw airport files does not delete this Parquet. A few GB at about $0.023 per GB-month is cents per month. Delete it yourself when the experiment is over.

`aws s3 rm` cannot take `--expected-bucket-owner`. Check the bucket first, then delete only the gold airport prefix:

```bash
aws s3api head-bucket \
  --bucket ecom-737334244495-dev-lake \
  --expected-bucket-owner 737334244495 \
  --region eu-north-1

aws s3 rm s3://ecom-737334244495-dev-lake/gold/airports/ \
  --recursive \
  --region eu-north-1
```

The trailing slash after `airports` matters. This command must not be pointed at `gold/` alone, because `gold/orders/` is the other job's output.

Dropping a Glue table does not delete the files.

## What this does not do

- It does not run from a pull request, and merging it does not apply or start the job.
- It does not change the gold-orders job or that job's role.
- It does not create a crawler.
- It does not read or write `raw/order-events/` or `gold/orders/`.
