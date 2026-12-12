# Infrastructure

Terraform skeleton for the data platform. One root module, three environments. Modules live under `modules/` and are wired in `main.tf`.

| Module | Creates |
| --- | --- |
| `networking` | VPC, two private subnets, gateway endpoints for S3 and DynamoDB |
| `data-lake` | Lake bucket, prefix markers, and prefix lifecycle |
| `analytics` | Glue database, external tables, Athena workgroup, saved queries. No IAM role |
| `glue-jobs` | One Glue job that writes Parquet gold orders, plus the one role that job assumes |
| `glue-airports` | One Glue job that writes Parquet airport gold tables, plus a separate role |
| `airports-map` | Private map bucket, CloudFront with origin access control, and the JSON export job. Wired from `infra/airports-map`, not from this root |
| `airports-scheduler` | One Python shell job, one Step Functions state machine, and one EventBridge Scheduler schedule. Off in the committed dev file. The schedule is created DISABLED |
| `relational` | PostgreSQL instance in the private subnets |
| `nosql` | Product catalog table |
| `streaming` | Event bus, order stream, Firehose delivery into `raw/` |
| `api` | Lambda and a health route |
| `llm` | Bedrock invoke role for review summaries |
| `observability` | Alarm topic, RDS CPU alarm, stream iterator-age alarm |

Each module has an `enable_*` variable. The default is true, so the example tfvars still describe the full stack. The committed dev file sets every flag false except `enable_data_lake`, `enable_analytics`, and `enable_glue_jobs`.

The design notes are in [docs/architecture.md](../docs/architecture.md).

## Check the skeleton

From the repository root, with Terraform 1.10+ and no AWS credentials:

```bash
make validate
```

`make check` also runs the repo linters. CI uses `terraform init -backend=false` so the backend block is not contacted.

Environment examples:

- `envs/dev/terraform.tfvars.example`
- `envs/staging/terraform.tfvars.example`
- `envs/prod/terraform.tfvars.example`

Backend examples use a placeholder bucket name `REPLACE_ME_STATE_BUCKET` and S3 lock files. They are partial backend configs, one state key per environment.

## Dev lake and catalog

Account `737334244495`, region `eu-north-1` only. The committed files are names, not secrets:

| Object | Name |
| --- | --- |
| Lake bucket | `ecom-737334244495-dev-lake` |
| Glue database | `ecom_737334244495_dev` |
| Athena workgroup | `ecom-737334244495-dev` |
| State bucket | `ecom-737334244495-dev-tfstate` |
| State key | `ecommerce-data-platform/dev/terraform.tfstate` |

The lake is already applied. `envs/dev/terraform.tfvars` enables the data lake, the analytics catalog, and the gold-orders Glue job. The lake module is unchanged: one general purpose bucket, versioning, SSE-S3 (`AES256`), Block Public Access, `BucketOwnerEnforced`, a bucket policy that denies non-TLS requests, lifecycle rules, and zero-byte keys `raw/`, `bronze/`, `silver/`, and `gold/`. It does not create an IAM role.

Analytics adds the Glue database, five external tables, the Athena workgroup, and five saved queries. Raw tables and `gold_reviews` are newline-delimited JSON. `gold_orders` is Snappy Parquet, partitioned by `order_date`. The workgroup pins Athena engine version 3, writes results to `s3://ecom-737334244495-dev-lake/athena-results/` with SSE-S3, and cancels a query that would scan more than 10 MiB (`10485760` bytes). Queries run as the caller. The walkthrough, including the permission checklist, is [docs/analytics.md](../docs/analytics.md).

The glue-jobs module uploads the script and a zip of the Python rules, creates one Glue 5.0 job (G.1X, 2 workers), and creates the one IAM role that job assumes. No crawler. The walkthrough is [docs/gold-orders-job.md](../docs/gold-orders-job.md). If that apply fails on IAM, stop and report the error. Do not widen the caller's permissions.

Left off on purpose: VPC, NAT, RDS, DynamoDB, Kinesis, Firehose, the streaming EventBridge bus, Lambda, API Gateway, Bedrock, alarms, and any IAM identity besides the Glue roles this file already applies. The daily airport scheduler is a separate module. `enable_airport_scheduler` is false here, so this file does not create it. Its walkthrough is [docs/airport-scheduler.md](../docs/airport-scheduler.md).

## Flight map

The animated map is a second Terraform root, [airports-map](airports-map/main.tf), with state key `ecommerce-data-platform/dev/airports-map.tfstate` in the same state bucket. It does not appear in a plan of this root. The bucket `ecom-737334244495-dev-airports-map` blocks public access. CloudFront reads it with origin access control. The walkthrough is [docs/airport-map.md](../docs/airport-map.md).

Apply is **Actions → Dev airports map** on `main` with confirm `apply-dev-airports-map`. The export is **Actions → Dev airports map export** with confirm `export-dev-airports-map`. Neither run is implied by a merge. If the apply fails on IAM, stop and report the error. Do not widen permissions and do not turn off Block Public Access.

The state bucket is not a Terraform resource. [scripts/dev_state_bucket.sh](../scripts/dev_state_bucket.sh) creates it in `eu-north-1` (`LocationConstraint` is required outside `us-east-1`) and sets the same public-access, encryption, versioning, and TLS defaults. Locking is the Terraform 1.10+ S3 lock file (`use_lockfile`). There is no DynamoDB lock table. The lake, the catalog, and the gold-job applies reuse `ecommerce-data-platform/dev/terraform.tfstate`. They do not create a second bucket. The flight map uses a different key in that same bucket.

Example tfvars still plan the full stack. Do not apply them for this account. Pass `-var-file` rather than copying an example to `terraform.tfvars`, so the environment stays on the command line. There is no `apply` target in the Makefile.

## How apply is gated

[`.github/workflows/dev-data-lake.yml`](../.github/workflows/dev-data-lake.yml) uses the existing access-key secrets `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. It does not use OIDC or an assumed role. The fmt/validate job in `ci.yml` is unchanged: `terraform init -backend=false`, no credentials.

- A pull request plans the dev lake, the catalog, the gold-orders job, and the airport Glue job, and never applies. The gold-orders guard still allows only that job's role. The airport job is a second role, allowed only under `module.glue_airports`, and its apply workflow is **Dev airports Glue job** with confirm `apply-dev-airports-glue-job`. The guard rejects every other IAM identity, every crawler, and every other module.
- Merge does not create resources.
- Apply the catalog and the job with **Actions → Dev Glue gold orders → Run workflow**, on `main`, confirm `apply-dev-glue-job`. **Actions → Dev lake and analytics** with `apply-dev-analytics` applies the same state. Do not run both at once. Any other branch, or any other confirm value, does not apply. The old confirm string `apply-dev-lake` does not apply.
- Start the job with **Actions → Dev Glue gold orders run**, on `main`, confirm `start-dev-gold-orders`. That workflow does not run Terraform.
- The daily airport scheduler is **Actions → Dev airports scheduler**, on `main`, confirm `apply-dev-airports-scheduler`. Leave `schedule_enabled` false the first time. That creates the schedule as DISABLED. A pull request only plans it.

The apply reuses the state bucket, plans, rejects a plan that would change the lake or add anything outside the allowed set, then applies that plan. Until you type the confirm string, AWS is unchanged. If the apply fails while creating the role, stop and report it.

## How raw files are landed

[`.github/workflows/land-dev-raw.yml`](../.github/workflows/land-dev-raw.yml) is a different workflow. It does not run Terraform. A pull request generates the small `test` scale and prints the three object keys and their sizes. Nothing is uploaded. The upload is **Actions → Land dev raw data → Run workflow**, on `main`, with confirm set to `land-dev-raw`. It puts gzip NDJSON at the fixed keys under `raw/order-events/`, `raw/product-catalog/`, and `raw/reviews/`. It does not write `gold/`, `athena-results/`, or the state bucket, and it does not create IAM. The walkthrough is [docs/landing-data.md](../docs/landing-data.md).

## Cost

An empty bucket has no minimum charge. You pay for what is stored and for requests. A few zero-byte prefix markers and the Terraform state object stay in the noise, and this free-plan account draws on the credit described for new accounts rather than a running database or a stream. Pricing: [Amazon S3 pricing](https://aws.amazon.com/s3/pricing/). The free-plan credit note is in the [Amazon S3 FAQs](https://aws.amazon.com/s3/faqs/).

The catalog and Athena do not add an idle server. Athena in `eu-north-1` is $5.00 per TB scanned, with a 10 MB minimum on successful and canceled queries. The Glue Data Catalog's first million objects and first million requests each month are free. The orders catalog is six tables and one workgroup capped at 10 MiB. The airport catalog adds eight tables and a second workgroup capped at 5 GiB. Citations and the console steps are in [docs/analytics.md](../docs/analytics.md). The airport layout is in [docs/airport-mega-dataset.md](../docs/airport-mega-dataset.md).

Versioning keeps old copies until they are deleted. The `raw/` lifecycle rule moves objects to Standard-IA after 90 days, which matters once data lands, not while the bucket is empty. `raw/airports/` expires after 30 days, and `glue-temp/` expires after 7 days, before that transition would apply to the airport prefix. Incomplete multipart uploads are aborted after 1 day. SSE-S3 is used instead of a customer-managed KMS key. The bucket is not a website and public access is blocked.
