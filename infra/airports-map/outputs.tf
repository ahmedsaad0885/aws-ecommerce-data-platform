output "bucket_name" {
  description = "Private map bucket."
  value       = module.airports_map.bucket_name
}

output "cloudfront_url" {
  description = "HTTPS URL of the flight map."
  value       = module.airports_map.cloudfront_url
}

output "distribution_id" {
  description = "CloudFront distribution id."
  value       = module.airports_map.distribution_id
}

output "job_name" {
  description = "Glue job that writes the JSON snapshot."
  value       = module.airports_map.job_name
}

output "role_arn" {
  description = "Role the map export job assumes."
  value       = module.airports_map.role_arn
}
