# The source's one states role, when the module creates it and a state machine needs it (the
# drain loop, the paged snapshot, the windowed backfill): allowed to invoke the functions those
# state machines run and nothing else. Brought in (existing_state_machine_role_arn), nothing is
# attached to it.

locals {
  create_states_role     = var.create_state_machine_role && (local.drain_loop || local.parallel)
  state_machine_role_arn = var.create_state_machine_role ? one(aws_iam_role.states[*].arn) : var.existing_state_machine_role_arn

  invoked_function_arns = concat(
    local.drain_loop ? [module.function.function_arn] : [],
    module.parallel[*].function_arn,
  )
}

data "aws_iam_policy_document" "states_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "states" {
  count = local.create_states_role ? 1 : 0

  name               = "${local.function_name}-states"
  assume_role_policy = data.aws_iam_policy_document.states_assume.json
  tags               = var.tags
}

data "aws_iam_policy_document" "invoke_function" {
  statement {
    actions   = ["lambda:InvokeFunction"]
    resources = flatten([for arn in local.invoked_function_arns : [arn, "${arn}:*"]])
  }
}

resource "aws_iam_role_policy" "states" {
  count = local.create_states_role ? 1 : 0

  name   = "invoke-function"
  role   = aws_iam_role.states[0].id
  policy = data.aws_iam_policy_document.invoke_function.json
}
