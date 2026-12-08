# The source's states role (_internal/states_role), when the module creates it and a state
# machine needs it (the drain loop): allowed to invoke the function and nothing else. Brought
# in (existing_state_machine_role_arn), nothing is attached to it.

module "states_role" {
  source = "../states_role"

  name              = "${local.function_name}-states"
  create            = var.roles.create_state_machine_role
  existing_role_arn = var.roles.existing_state_machine_role_arn
  function_arns     = [module.function.function_arn_static]
  tags              = var.tags
}

locals {
  state_machine_role_arn = module.states_role.role_arn
}
