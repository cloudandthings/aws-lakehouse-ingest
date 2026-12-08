# What differs between environments, set in env/<env>.tfvars. The platform and the data source
# files are the same in every environment. Variables a data source file needs per environment
# (VPC, subnets, security groups, secret ARNs, image digests) are declared beside it, in that
# source's own .tf file or here, and set in the same var files.

# No default on purpose: the region decides where the lake data lives. Pick the one the client's
# data residency rules allow (POPIA: af-south-1, Cape Town, keeps it in South Africa).
variable "region" {
  description = "AWS region every resource, and so all lake data, is created in."
  type        = string
}

variable "assume_role_arn" {
  description = "Role in the environment's account that Terraform assumes. Null: use the credentials as they are."
  type        = string
  default     = null
}

variable "name_prefix" {
  description = "Prefix for the shared resources; bucket names must be globally unique."
  type        = string
}

variable "existing_glue_role_arn" {
  description = "Glue role from your IAM repo, for the silver and maintenance jobs: docs/deployment.md lists what it must allow."
  type        = string
}

variable "dag_bucket" {
  description = "Bucket your Airflow DAG sync reads; each pipeline's DAG file lands at <dag_prefix>/<source_id>__<name>.yaml (or .py, a custom DAG)."
  type        = string
}

variable "dag_prefix" {
  description = "Key prefix of the DAG files in dag_bucket."
  type        = string
  default     = "dags"
}

variable "glue_artifacts_dir" {
  description = "`mise run silver:package` output (default build/silver in the repo root): silver_glue.zip and the job scripts."
  type        = string
  default     = "../build/silver"
}

variable "schedules_enabled" {
  description = "false creates every generated DAG paused (is_paused_upon_creation), for dev: nothing runs on a schedule until someone unpauses it. Manual runs work either way."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Default tags."
  type        = map(string)
  default     = { project = "bronze" }
}

# Declared here so the delivery tasks can always pass it; the data source files read it.
# tflint-ignore: terraform_unused_declarations
variable "image_tag" {
  description = "Tag of the Lambda images in this environment's ECR (the commit: `mise run release:build --env <env>` pushes it, `deploy:plan` / `deploy:apply` pass it). Data source files use it; null when the root deploys only the platform."
  type        = string
  default     = null
}
