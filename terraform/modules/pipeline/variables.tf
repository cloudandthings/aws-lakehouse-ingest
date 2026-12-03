variable "data_source" {
  description = "The data_source module this pipeline belongs to (pass the module: data_source = module.<source_id>): its source_id, kind, lake, connection, shared function and the defaults of its pipelines."
  type = object({
    source_id          = string
    kind               = string
    source_system_name = string
    lake               = any
    client             = optional(any)
    connection         = optional(any)
  })
}

variable "name" {
  description = "The table: the bronze folder <source_id>/<name>/, the dlt pipeline name <source_id>__<name>, the silver table silver.<source_id>__<name>. ^[a-z][a-z0-9_]*$ with no '__'."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]*$", var.name)) && !strcontains(var.name, "__")
    error_message = "name must match ^[a-z][a-z0-9_]*$ with no '__': <source_id>__<name> must split unambiguously."
  }
}

variable "bronze" {
  description = "How the table is ingested, exactly one of: standard (the data source's shared function: one entry of the bronze config's resources (api, docs/api/configuration.md) or tables (db), without name, which is the pipeline's, or pipeline_name, which is always <source_id>__<name>), or custom (not built yet). Typed any so an unknown attribute fails rather than being dropped."
  type        = any
}

variable "silver" {
  description = "The table's silver, or null (bronze only): exactly one of config (the silver config document, docs/silver/configuration.md; runs on the lake's shared silver job; source_id, table and kind are filled in, and if given must match) or custom (not built yet). Typed any so an unknown attribute fails rather than being dropped."
  type        = any
  default     = null
}
