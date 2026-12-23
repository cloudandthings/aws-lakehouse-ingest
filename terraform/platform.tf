# The shared lakehouse platform: created once per environment, shared by every data source file.
# Each <data source>.tf (module "<source_id>", kind api or db, and its pipelines) takes
# `lake = module.platform`. Copy terraform/examples/api or examples/db for the shape of one.
# What the platform creates: terraform/README.md "The lakehouse platform".
#
# A function needs its image in ECR before it can be created, so the first apply of an
# environment is the platform alone (`terraform apply -target=module.platform`), then the images are pushed.

module "platform" {
  source = "./modules/lakehouse_platform"

  name_prefix            = var.name_prefix
  existing_glue_role_arn = var.existing_glue_role_arn
  glue_artifacts_dir     = var.glue_artifacts_dir
  dag_bucket             = var.dag_bucket
  dag_prefix             = var.dag_prefix
  schedules_enabled      = var.schedules_enabled
  tags                   = var.tags
}
