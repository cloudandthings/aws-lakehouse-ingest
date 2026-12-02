# STEP 3b — the database source "inventory", from sources/inventory/.
#
# Same shape as shopfront.tf, with what a database adds:
#   - the function (bronze-db-inventory, x86_64) runs INSIDE your VPC, with its own security
#     group allowing egress to the database on connection.port (5432) and HTTPS for AWS APIs
#   - you must allow that security group in the database's ingress (output
#     function_security_group_ids)

module "inventory" {
  source = "../../modules/pipeline"
  kind   = "db" # a database source (the bronze_db function): the config has `tables`

  # Roles are off by default. Created here so the example applies on its own; production
  # passes existing ARNs from the IAM repo (existing_*_role_arn, docs/deployment.md).
  create_function_role      = true
  create_state_machine_role = true

  source_id  = "inventory"
  config_dir = "${path.module}/sources/inventory"

  lake     = module.platform
  function = { image_uri = "${module.platform.db_repository_url}:${var.db_image_tag}" }

  # db-only settings, required for kind = "db": the network the function runs in.
  db = {
    vpc_id      = var.vpc_id
    subnet_ids  = var.subnet_ids
    cidr_blocks = var.inventory_db_cidr_blocks

    # Optional extras for big tables (each adds a second "parallel" function):
    #   backfill_state_machine = true   # the manual DAG can then backfill in parallel windows
    # and a schedules.yaml group with page_size adds a paged-snapshot state machine.
  }

  alarm_actions = [aws_sns_topic.alarms.arn]
  dag_bucket    = var.dag_bucket
}
