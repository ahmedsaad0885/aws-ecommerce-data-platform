# Dev flight map. Own state key, own bucket, own Glue job.
# Applying the lake, the catalog, or the mega airport job does not plan this
# stack, and applying this stack does not plan those resources.

module "airports_map" {
  source = "../modules/airports-map"

  name             = var.name
  aws_region       = var.aws_region
  lake_bucket_name = var.lake_bucket_name
}
