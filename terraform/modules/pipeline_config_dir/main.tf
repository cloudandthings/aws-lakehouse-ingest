# Internal: reads a pipeline's config_dir for pipeline_api and pipeline_db. It checks only the
# folder's layout; the callers merge their variables over what it returns and validate the result.
#
#   <dir>/bronze.yaml                   the bronze config without its table list
#   <dir>/schedules.yaml                optional: the schedule groups, as the module's `schedules`
#   <dir>/tables/<table>/bronze.yaml    one entry of the table list; its name is the folder
#   <dir>/tables/<table>/silver.yaml    optional: the table's silver config
#
# YAML is a superset of JSON, so any of them may be written as JSON. An empty file is an empty
# map (a file holding only comments is a yamldecode error). *.md files and dotfiles are ignored.

locals {
  dirs = var.dir == null ? [] : [trimsuffix(var.dir, "/")]

  files = flatten([for d in local.dirs : tolist(fileset(d, "**"))])
  stray = [
    for f in local.files : f
    if !can(regex("^(bronze\\.yaml|schedules\\.yaml|tables/[a-z0-9_]+/(bronze|silver)\\.yaml|(.*/)?[^/]*\\.md|(.*/)?\\.[^/]*)$", f))
  ]

  table_names = sort(distinct(flatten([
    for d in local.dirs : [for f in fileset("${d}/tables", "*/bronze.yaml") : dirname(f)]
  ])))
  silver_names = sort(distinct(flatten([
    for d in local.dirs : [for f in fileset("${d}/tables", "*/silver.yaml") : dirname(f)]
  ])))

  bronze = merge([for d in local.dirs : yamldecode(coalesce(trimspace(file("${d}/bronze.yaml")), "{}"))]...)

  raw_tables = merge([for d in local.dirs : {
    for t in local.table_names : t => yamldecode(coalesce(trimspace(file("${d}/tables/${t}/bronze.yaml")), "{}"))
  }]...)
  misnamed = [for t, x in local.raw_tables : t if try(x.name, t) != t]

  schedules = merge([for d in local.dirs : yamldecode(coalesce(trimspace(file("${d}/schedules.yaml")), "{}")) if fileexists("${d}/schedules.yaml")]...)

  silver = merge([for d in local.dirs : {
    for t in local.silver_names : t => { config = yamldecode(coalesce(trimspace(file("${d}/tables/${t}/silver.yaml")), "{}")) }
  }]...)
}
