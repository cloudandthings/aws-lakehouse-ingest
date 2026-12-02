variable "dir" {
  description = "The pipeline's config_dir (null: none; every output is empty)."
  type        = string
  default     = null
}

variable "tables_key" {
  description = "Key of the table list in the bronze config: resources (bronze_api) or tables (bronze_db)."
  type        = string
}

variable "schedule_keys" {
  description = "Keys a schedule group may have (the caller's `schedules` attributes)."
  type        = list(string)
}
