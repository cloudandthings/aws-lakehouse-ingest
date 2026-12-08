# STEP 0 — what differs between environments. The source itself (shopfront.tf) is the same
# everywhere; only these values change, set in terraform.tfvars.

# No default on purpose: the region decides where the lake data lives. Pick the one the client's
# data residency rules allow (POPIA: personal information of South Africans sent abroad needs a
# legal basis; af-south-1, Cape Town, keeps it in South Africa). The state backend's region is set
# separately, in versions.tf.
variable "region" {
  description = "AWS region every resource, and so all lake data, is created in."
  type        = string
}

variable "name_prefix" {
  description = "Prefix for the shared resources; bucket names must be globally unique."
  type        = string
}

variable "image_tag" {
  description = "Tag of the bronze_api image in the platform's ECR repository: what `mise run docker:push --api-repo` prints. The functions run the digest it points at."
  type        = string
}

variable "architecture" {
  description = "Platform the image was built for: arm64 (docker:build default) or x86_64."
  type        = string
  default     = "arm64"
}

variable "shopfront_base_url" {
  description = "shopfront's API root: the sandbox in dev, production in prod."
  type        = string
  default     = "https://api.shopfront.example/v1/"
}

variable "orders_export_function_arn" {
  description = "ARN of your own Lambda function that ingests shopfront's orders export (custom ingestion, docs/bronze-contract.md): built and deployed outside this example."
  type        = string
}

variable "inventory_sync_state_machine_arn" {
  description = "ARN of your own Step Functions state machine that ingests shopfront's inventory (custom ingestion, docs/bronze-contract.md): built and deployed outside this example."
  type        = string
}

variable "refunds_export_role_arn" {
  description = "ARN of an existing Lambda execution role for the refunds_export function that the pipeline deploys from a zip (custom ingestion, docs/bronze-contract.md): owned by your IAM repo, which grants it the custom_ingest_role_policies output."
  type        = string
}

variable "glue_artifacts_dir" {
  description = "`mise run silver:package` output (default build/silver in the repo root): silver_glue.zip and the job scripts."
  type        = string
}

variable "dag_bucket" {
  description = "Bucket your Airflow DAG sync reads; each pipeline's DAG file lands at dags/<source_id>__<name>.yaml (or .py, a custom DAG)."
  type        = string
}

variable "alarm_email" {
  description = "Subscribe this address to the alarm topic (confirm the email AWS sends). Null: topic without subscribers."
  type        = string
  default     = null
}

variable "tags" {
  description = "Default tags."
  type        = map(string)
  default     = { project = "bronze" }
}
