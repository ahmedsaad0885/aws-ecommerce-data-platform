# How we work

The data path is the product. Dashboards can live elsewhere later. Changes land through a branch and a pull request.

## Branch and pull request

1. Branch from `main`.
2. Keep the change reviewable. A new service, a schema change, or a module change should be its own pull request once the scaffold is in.
3. Open a pull request using the template.
4. Wait for CI. GitHub Actions runs Terraform `fmt` and `validate` with `-backend=false`, a structure check, a Python compile, and markdown lint. The pipeline workflow installs pytest, runs the gold-order tests, transforms `data/samples/order_events.ndjson`, and fails the job when that gold row does not match the contract. Those two workflows have no AWS credentials and no `terraform apply` step. The dev lake and analytics workflow is separate: it plans on a pull request and applies only from a manual run on `main`. The raw landing workflow is also separate: a pull request generates the small `test` scale and prints the S3 keys it would write. It uploads only from a manual run on `main` after you type `land-dev-raw`.

`make check` runs the same checks locally. It needs Terraform 1.10 or newer and Python 3.12 or newer. It does not need AWS credentials. `make pipeline` runs the gold-order transform and its tests. That target needs pytest, which it installs from `pipelines/requirements-dev.txt`.

## What stays out of git

- AWS access keys, passwords, and `.pem` files
- `backend.hcl` and `*.tfvars` copied from the examples for staging or prod
- `.terraform/`, state files, and Lambda zip builds
- `data/generated/`, the beefy output of `make dataset`

`infra/envs/dev/terraform.tfvars` and `infra/envs/dev/backend.hcl` are committed. They name the dev lake and the state bucket, including account `737334244495`. They do not contain keys.

RDS master passwords are not Terraform inputs. The relational module sets `manage_master_user_password`, so a future apply would store the password in Secrets Manager.

## What CI is allowed to do

The fmt/validate workflow has no AWS credentials and no `terraform apply` step. Do not add one there.

The dev lake and analytics workflow, and the dev Glue gold-orders workflow, may read the existing access-key secrets. They plan on a pull request. They apply only when someone runs them from `main` and types `apply-dev-analytics` or `apply-dev-glue-job`. They must not assume a role and must not request `id-token`. The only IAM role either apply may create is the one gold-orders Glue role. They must not apply the VPC, database, stream, API, or Bedrock. A separate workflow starts the job only from `main` with `start-dev-gold-orders`. It does not apply Terraform. Details: [infra/README.md](infra/README.md), [docs/analytics.md](docs/analytics.md), and [docs/gold-orders-job.md](docs/gold-orders-job.md).

The flight map workflows are separate again. **Dev airports map** plans on a pull request and applies only from `main` with confirm `apply-dev-airports-map`. **Dev airports map export** starts the export job only from `main` with confirm `export-dev-airports-map`. They use a different state key from the lake, they use the same access-key secrets, and they do not assume a role. Details: [docs/airport-map.md](docs/airport-map.md).

The raw landing workflow may use the same access-key secrets, and only on the manual upload. A pull request does not configure credentials. The upload runs only from `main` when the confirm string is `land-dev-raw`. It puts three gzip objects under `raw/` and must not delete objects, must not write `gold/` or `athena-results/`, and must not touch the state bucket. It does not run Terraform and it does not change IAM. Details: [docs/landing-data.md](docs/landing-data.md).

## Contracts

`data/schemas/` is the starting contract for orders, reviews, and the product catalog, and for the airport streams. A change to a field updates the JSON Schema and the Avro record in the same pull request, plus a synthetic sample when the sample would otherwise be invalid.

`data/samples/ecom/` and `data/samples/airports/` are the `sample` scale at seed 42. Regenerate them with `make dataset-sample` and do not hand-edit the rows. The beefy files stay out of git.
