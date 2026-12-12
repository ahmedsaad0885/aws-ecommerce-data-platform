# E-commerce data platform

Data path for retail orders on AWS: land source data, shape it, and serve it. The domain is customers, products, orders, and reviews. A BI owner can sit on the analytical tables later. This repository is the platform those tables come from.

This repository holds the architecture, the contracts, a Terraform skeleton, a local gold transform for order events, and a Glue job that writes the same rows as Parquet. Pull requests and merges do not deploy the platform. The dev S3 lake in `eu-north-1` is already created. Manual workflows register the catalog and can apply the Glue job. See [infra/README.md](infra/README.md), [docs/analytics.md](docs/analytics.md), and [docs/gold-orders-job.md](docs/gold-orders-job.md).

## Vision

Shop systems remain the source of checkouts and catalog edits. This platform takes a copy and makes it usable:

1. Land immutable source data in a lake.
2. Refine it from raw events into conformed entities and a small set of marts.
3. Serve one-order and catalog reads from stores built for that access pattern.
4. Leave scans and future dashboards on the lake.
5. Add a short review summary from a small model once the review records exist.
6. Keep order events on a stream so a later consumer can react without waiting for the batch.

The first cut is batch. Streaming resources are declared so the path is visible, and the consumer is a later milestone.

Two synthetic datasets sit in front of that path: a larger e-commerce world that still matches the order contracts, and an airport traffic history (flights, passengers, weather, fuel, reroutes). Both are generated locally. See [docs/datasets.md](docs/datasets.md). The flight map that plays that history back is [docs/airport-map.md](docs/airport-map.md). It is a separate Terraform state: a private S3 bucket, CloudFront with origin access control, and a small Glue export. Merging does not publish it.

## Architecture

Full diagram, service map, and the reasoning behind each choice: [docs/architecture.md](docs/architecture.md). Entity definitions and contracts: [docs/data-model.md](docs/data-model.md).

Flow, in one pass:

1. Orders, catalog files, and reviews land in an S3 lake (`raw/`, then `bronze/`, `silver/`, `gold/`).
2. Order lifecycle events also go to EventBridge, then Kinesis, then Firehose back into `raw/order-events/`.
3. Glue holds the catalog. Athena queries gold. That is the analytical path for a future BI owner. The dev catalog and workgroup are described in [docs/analytics.md](docs/analytics.md). They are empty until files are landed, and they are not created until the manual apply. A second manual workflow can land the beefy raw files. See [docs/landing-data.md](docs/landing-data.md).
4. Gold loads an RDS PostgreSQL database, which is the serving copy for orders, customers, and reviews.
5. A DynamoDB table serves product lookups by id and by category.
6. API Gateway and Lambda expose `GET /health`. Order and product routes wait for authentication.
7. A Bedrock role is reserved for summarizing reviews into `reviews.summary`. Nothing invokes a model.
8. CloudWatch alarms cover RDS CPU and Kinesis iterator age. An SNS topic receives them and has no subscriptions yet.

Environments are `dev`, `staging`, and `prod`. They share one Terraform root. Each environment has its own variable file and its own remote state key. See [infra/README.md](infra/README.md).

## Roadmap

| Stage | What "done" means |
| --- | --- |
| v0 Scaffold | Docs, contracts, Terraform that validates, CI, Python stubs. |
| v1 Batch lakehouse | A local Python transform turns `data/samples/order_events.ndjson` into one gold order row per order. A Glue job runs those same rules on `raw/order-events/` and writes Snappy Parquet under `gold/orders/`. Applying it is manual. |
| v2 APIs | Authentication in front of order and product reads. RDS loaded from gold. Catalog projection filled. A network path to RDS chosen deliberately, because the current Lambda is outside the VPC. |
| v3 Streaming | A consumer on the order stream updates silver and a low-latency order status without waiting for the batch. |
| v4 LLM | Bedrock writes a short summary onto reviews, bounded by the prompt contract in `services/llm`. |

v1 is the local gold transform plus the Glue job that writes `gold/orders/order_date=.../` as Parquet. The dev lake bucket exists. The catalog, the raw landing, and the job are applied by hand, not by a merge. A manual workflow can land the beefy raw files under `raw/`. v2 remains the read API and the load into PostgreSQL. Landing steps: [docs/landing-data.md](docs/landing-data.md). The job: [docs/gold-orders-job.md](docs/gold-orders-job.md).

## Repository layout

```text
infra/                 Terraform root, modules, and per-environment examples
infra/airports-map/    Separate state for the flight map bucket, CloudFront, and export job
apps/airports-map/     Static flight map. No build step
pipelines/             Local gold-order transform, dataset generators, map export, and tests
services/api/          Lambda stub for the read API
services/llm/          Review-summary contract, no model call
data/schemas/          JSON Schema, Avro, and SQL contracts
data/samples/          Synthetic records
docs/                  Architecture and data model
.github/workflows/     Validate and pipeline tests; dev plan; manual catalog, landing, Glue, and map applies
```

## Run checks locally

Install Terraform 1.10 or newer (CI uses 1.17.1) and Python 3.12 or newer. From the repository root:

```bash
make check
```

That formats Terraform, runs `terraform init -backend=false` and `terraform validate`, checks links and JSON contracts, compiles the Python, and lints markdown. No AWS account is involved.

`make validate` is the Terraform slice on its own.

`make pipeline` installs pytest, runs the order-transform tests, writes `pipelines/out/gold_orders.ndjson` from `data/samples/order_events.ndjson`, and checks that file. Details: [pipelines/README.md](pipelines/README.md).

`make dataset` writes the beefy e-commerce and airport histories under `data/generated/`. That directory is gitignored. `make dataset-ecom` and `make dataset-airports` run one side. `make dataset-sample` rewrites the small committed snapshots at seed 42. Scales and overrides: [docs/datasets.md](docs/datasets.md). The mega airport preset is one day at a time (`make dataset-airports-mega-day`); size and layout are in [docs/airport-mega-dataset.md](docs/airport-mega-dataset.md). A paused daily scheduler that generates one later day and then builds gold is in [docs/airport-scheduler.md](docs/airport-scheduler.md). Merging that workflow does not start it.

`make land-dry-run` prints the three dev-lake object keys and the gzip sizes for the small `test` scale. It does not call AWS and it does not upload. The manual upload, which uses the beefy scale, is in [docs/landing-data.md](docs/landing-data.md).

There is no local cloud emulator. A local PostgreSQL loaded from `data/schemas/sql/ops_postgres.sql` is a reasonable v2 step, still without cloud credentials.

## Contributing

Branch from `main`, open a pull request, and let CI pass. Details: [CONTRIBUTING.md](CONTRIBUTING.md).
