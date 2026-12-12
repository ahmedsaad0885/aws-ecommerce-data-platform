# Partial backend. Supply the rest from envs/dev/backend.hcl at init time.
# This state key is not the shared dev lake state. CI uses init -backend=false.
terraform {
  backend "s3" {}
}
