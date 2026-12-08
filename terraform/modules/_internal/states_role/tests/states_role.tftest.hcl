# Offline: mocked AWS provider, plan only. A source's states role, created or brought in.

mock_provider "aws" {
  override_during = plan

  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/fn-states" }
  }
}

variables {
  name   = "fn-states"
  create = true
  function_arns = [
    "arn:aws:lambda:eu-west-1:123456789012:function:fn",
    "arn:aws:lambda:eu-west-1:123456789012:function:fn-parallel",
  ]
  tags = {}
}

run "created" {
  command = plan

  assert {
    condition     = aws_iam_role.this[0].name == "fn-states" && output.role_name == "fn-states" && output.role_arn == "arn:aws:iam::123456789012:role/fn-states"
    error_message = "The created role is named as passed in."
  }

  assert {
    condition     = one(one(data.aws_iam_policy_document.assume.statement).principals).identifiers == toset(["states.amazonaws.com"])
    error_message = "Step Functions assumes the role."
  }

  assert {
    condition = (
      one(data.aws_iam_policy_document.invoke_function.statement).actions == toset(["lambda:InvokeFunction"])
      && output.invoked_resources == toset([
        "arn:aws:lambda:eu-west-1:123456789012:function:fn",
        "arn:aws:lambda:eu-west-1:123456789012:function:fn:*",
        "arn:aws:lambda:eu-west-1:123456789012:function:fn-parallel",
        "arn:aws:lambda:eu-west-1:123456789012:function:fn-parallel:*",
      ])
      && length(aws_iam_role_policy.this) == 1
    )
    error_message = "The created role may invoke the functions passed in (and their versions and aliases), and nothing else."
  }
}

run "brought_in" {
  command = plan

  variables {
    create            = false
    existing_role_arn = "arn:aws:iam::123456789012:role/shared-states"
  }

  assert {
    condition     = output.role_arn == var.existing_role_arn && output.role_name == null
    error_message = "A role brought in is passed through."
  }

  assert {
    condition     = length(aws_iam_role.this) + length(aws_iam_role_policy.this) == 0
    error_message = "Nothing is created or attached to a role brought in."
  }
}

run "none" {
  command = plan

  variables {
    create = false
  }

  assert {
    condition     = output.role_arn == null
    error_message = "Not created and none brought in: no role."
  }
}

run "role_policy_outputs_for_the_iam_repo" {
  command = plan

  assert {
    condition     = output.role_policy_json == aws_iam_role_policy.this[0].policy && output.role_trust_principal == "states.amazonaws.com"
    error_message = "role_policy_json is the document attached to the created role, with its trust principal."
  }
}

run "role_policy_output_with_a_role_brought_in" {
  command = plan

  variables {
    create            = false
    existing_role_arn = "arn:aws:iam::123456789012:role/shared-states"
  }

  assert {
    condition     = output.role_policy_json != null
    error_message = "The document is output for a role brought in too."
  }
}
