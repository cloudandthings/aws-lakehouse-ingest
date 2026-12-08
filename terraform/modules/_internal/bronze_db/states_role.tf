# The data source's one states role (_internal/states_role), when the module creates it: allowed to
# invoke the functions those state machines run and nothing else. Brought in
# (existing_state_machine_role_arn), nothing is attached to it.

module "states_role" {
  source = "../states_role"

  name              = "${local.function_name}-states"
  create            = var.roles.create_state_machine_role
  existing_role_arn = var.roles.existing_state_machine_role_arn
  function_arns = concat(
    [module.function.function_arn_static],
    module.parallel[*].function_arn_static,
  )
  tags = var.tags
}

locals {
  state_machine_role_arn = module.states_role.role_arn
}
