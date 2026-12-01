# The source's states role, when the module creates it and a state machine needs it (the drain
# loop): allowed to invoke the function and nothing else. Brought in (existing_state_machine_role_arn),
# nothing is attached to it.

locals {
  create_states_role     = var.create_state_machine_role && local.drain_loop
  state_machine_role_arn = var.create_state_machine_role ? one(aws_iam_role.states[*].arn) : var.existing_state_machine_role_arn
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
    resources = [module.function.function_arn, "${module.function.function_arn}:*"]
  }
}

resource "aws_iam_role_policy" "states" {
  count = local.create_states_role ? 1 : 0

  name   = "invoke-function"
  role   = aws_iam_role.states[0].id
  policy = data.aws_iam_policy_document.invoke_function.json
}
