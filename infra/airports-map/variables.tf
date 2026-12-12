variable "aws_region" {
  description = "Region for the map bucket and the Glue job."
  type        = string

  validation {
    condition     = var.aws_region == "eu-north-1"
    error_message = "The airports map dev stack stays in eu-north-1."
  }
}

variable "name" {
  description = "Name prefix including environment. The bucket is this value plus -airports-map."
  type        = string
}

variable "lake_bucket_name" {
  description = "Existing lake bucket the export reads. This stack does not create it."
  type        = string

  validation {
    condition     = var.lake_bucket_name == "ecom-737334244495-dev-lake"
    error_message = "The airports map dev stack reads ecom-737334244495-dev-lake."
  }
}
