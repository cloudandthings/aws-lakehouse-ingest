# STEP 0 — what differs per environment (dev, prod...). Values go in terraform.tfvars
# (copy terraform.tfvars.example). Everything about the sources themselves is in sources/.

variable "region" {
  description = "AWS region."
  type        = string
  default     = "eu-west-1"
}

variable "name_prefix" {
  description = "Prefix for the shared resources (bucket, ECR, Glue jobs); bucket names must be globally unique."
  type        = string
}

variable "glue_artifacts_dir" {
  description = "`mise run silver:package` output (build/silver in the repo root): silver_glue.zip and the job scripts."
  type        = string
}

variable "dag_bucket" {
  description = "Bucket your Airflow DAG sync reads; each source's YAML lands at dags/<source_id>.yaml."
  type        = string
}

variable "api_image_tag" {
  description = "Tag of the bronze_api image pushed to the platform's api ECR repository (phase 2 of the first apply)."
  type        = string
}

variable "db_image_tag" {
  description = "Tag of the bronze_db image (linux/amd64) pushed to the platform's db ECR repository."
  type        = string
}

variable "vpc_id" {
  description = "VPC with a route to the inventory database (db functions run inside a VPC)."
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets for the db functions, with a path to S3 and Secrets Manager (VPC endpoints or NAT)."
  type        = list(string)
}

variable "inventory_db_cidr_blocks" {
  description = "CIDR blocks of the inventory database: the db function's security group may reach these on the connection port."
  type        = list(string)
}

variable "alarm_email" {
  description = "Subscribe this address to the alarm topic (confirm the email AWS sends). Null: no subscriber."
  type        = string
  default     = null
}

variable "tags" {
  description = "Tags on every resource."
  type        = map(string)
  default     = { project = "lakehouse" }
}
