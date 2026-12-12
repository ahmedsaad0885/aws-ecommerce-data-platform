# Dev remote state for the flight map only. Names only; no secrets.
# Same bucket as the lake stack, different key, so the two applies do not
# plan each other's resources. Locking is the Terraform 1.10+ S3 lock file.
bucket       = "ecom-737334244495-dev-tfstate"
key          = "ecommerce-data-platform/dev/airports-map.tfstate"
region       = "eu-north-1"
encrypt      = true
use_lockfile = true
