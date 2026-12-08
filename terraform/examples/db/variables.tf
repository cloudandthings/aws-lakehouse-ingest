# STEP 0 — what differs between environments. The source itself (inventory.tf) is the same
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
  description = "Tag of the bronze_db image (linux/amd64) in the platform's ECR repository: what `mise run docker:push --db-repo` prints. The functions run the digest it points at."
  type        = string
}

variable "vpc_id" {
  description = "VPC with a route to the database."
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets for the functions, with a path to S3 and Secrets Manager (endpoints or NAT)."
  type        = list(string)
}

variable "db_cidr_blocks" {
  description = "CIDR blocks of the database server."
  type        = list(string)
}

variable "glue_artifacts_dir" {
  description = "`mise run silver:package` output (default build/silver in the repo root): silver_glue.zip and the job scripts."
  type        = string
}

variable "dag_bucket" {
  description = "Bucket your Airflow DAG sync reads; each pipeline's DAG file lands at dags/<source_id>__<name>.yaml."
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
