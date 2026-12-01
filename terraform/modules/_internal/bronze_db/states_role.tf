# The source's one states role (_internal/states_role), when the module creates it and a state
# machine needs it (the drain loop, the paged snapshot, the windowed backfill): allowed to
# invoke the functions those state machines run and nothing else. Brought in
# (existing_state_machine_role_arn), nothing is attached to it.

module "states_role" {
  source = "../states_role"

  name              = "${local.function_name}-states"
  create            = var.roles.create_state_machine_role && (local.drain_loop || local.parallel)
  existing_role_arn = var.roles.existing_state_machine_role_arn
  function_arns = concat(
    local.drain_loop ? [module.function.function_arn] : [],
    module.parallel[*].function_arn,
  )
  tags = var.tags
}

locals {
  state_machine_role_arn = module.states_role.role_arn
}
