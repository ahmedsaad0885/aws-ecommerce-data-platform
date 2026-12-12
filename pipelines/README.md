# Pipelines

Local batch transforms. The order transform and the dataset generators use the Python standard library. Tests need pytest. They do not use AWS credentials and they do not call the network. The flight-map Glue entry imports Spark and boto3 only when that job runs.

## Gold orders

`python -m pipelines.orders` reads order lifecycle events and writes one gold row per `order_id`. The columns follow [data/schemas/sql/gold.sql](../data/schemas/sql/gold.sql) for `gold_orders`, including the `order_date` partition value on the row.

The local file is NDJSON. `total_amount` stays a two-place decimal string so the cents match `DECIMAL(12, 2)` exactly. The Glue table keeps that string inside Snappy Parquet. The saved Athena query casts it with `CAST(total_amount AS DECIMAL(12, 2))`. `order_date` is the directory name in the lake.

### Rules

Events are grouped by `order_id`. Input order does not matter. The latest event wins, ordered by `occurred_at` and then `event_id`. That event supplies:

| Gold column | Source |
| --- | --- |
| `status` | `OrderPlaced` to `placed`, `OrderPaid` to `paid`, `OrderShipped` to `shipped`, `OrderCancelled` to `cancelled` |
| `customer_id`, `currency`, `total_amount` | The same latest event |
| `item_count` | The number of lines on that event. A line with quantity 2 still counts as one. Two events for one order still count as the lines, once. |
| `placed_at` | The earliest `OrderPlaced` timestamp, written in UTC. Later events do not move it. If the file has no `OrderPlaced`, the earliest event time is used. |
| `order_date` | The UTC calendar date of `placed_at`. A payment after midnight stays on the placement date. |

Rows are sorted by `order_id`. The write is byte-stable: compact JSON, UTF-8, and a single trailing newline per row.

### Sample

[data/samples/order_events.ndjson](../data/samples/order_events.ndjson) has `evt_1001` (`OrderPlaced` at `2026-01-15T14:03:00Z`) and `evt_1002` (`OrderPaid` at `2026-01-15T14:05:00Z`) for `ord_1001`. The line is `prd_2001` with quantity 2. The gold file is one row:

```json
{"order_id":"ord_1001","customer_id":"cus_1001","status":"paid","currency":"USD","total_amount":"24.00","placed_at":"2026-01-15T14:03:00Z","item_count":1,"order_date":"2026-01-15"}
```

### Run

From the repository root, with Python 3.12 or newer:

```bash
make pipeline
```

That installs pytest, runs the unit tests and the sample fixture, writes `pipelines/out/gold_orders.ndjson`, and checks the file. The output directory is gitignored.

The same steps one at a time:

```bash
python3 -m pip install -r pipelines/requirements-dev.txt
python3 -m pytest pipelines/tests -q
python3 -m pipelines.orders transform \
  --input data/samples/order_events.ndjson \
  --output pipelines/out/gold_orders.ndjson
python3 -m pipelines.orders check \
  --output pipelines/out/gold_orders.ndjson
```

`python -m pipelines` is the same CLI. `.github/workflows/pipelines.yml` runs the install, the tests, the transform, and the check on every pull request. A mismatch exits non-zero.

Silver line output (the `prd_2001` quantity and unit price as their own rows) is a later write. This job proves the gold order grain. Field meanings: [docs/data-model.md](../docs/data-model.md).

### Glue job

`pipelines/glue_gold_orders.py` runs the same `collapse_events` rules in Spark and writes Snappy Parquet partitioned by `order_date`. It reads gzip NDJSON, which is the object the raw landing workflow puts at `raw/order-events/order_events.ndjson.gz`. `pipelines/tests/test_spark_gold.py` requires those Parquet rows to equal the Python rows. The Glue entry, the role, the cost, and the Athena check are in [docs/gold-orders-job.md](../docs/gold-orders-job.md). Queries still run as the IAM user who starts them. Landing steps: [docs/landing-data.md](../docs/landing-data.md). Console steps for the workgroup are in [docs/analytics.md](../docs/analytics.md).

## Synthetic datasets

`python -m pipelines.datasets` writes the e-commerce world and the airport traffic history. The modules are standard library only. `make dataset` writes the beefy scale under `data/generated/`. pytest uses the `test` scale and checks the committed `sample` snapshots. The gold transform is unchanged: a generated order file is valid input, and the tiny sample above is still the fixture `make pipeline` checks. Commands and scales: [docs/datasets.md](../docs/datasets.md). Airport rules: [docs/airport-data-model.md](../docs/airport-data-model.md). The mega airport preset, written one day at a time, is [docs/airport-mega-dataset.md](../docs/airport-mega-dataset.md).

## Flight map export

`pipelines/airports_map_export.py` turns gold Parquet into the JSON the flight map plays. The functions above `run_job` do not import Spark. `pipelines/tests/test_airports_map_export.py` covers the sample, the KPIs, and the file shape. The Glue entry is the same file. What the files mean, and how to start the job, is [docs/airport-map.md](../docs/airport-map.md).
