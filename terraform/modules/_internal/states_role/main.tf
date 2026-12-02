data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "this" {
  count = var.create ? 1 : 0

  name               = var.name
  assume_role_policy = data.aws_iam_policy_document.assume.json
  tags               = var.tags
}

data "aws_iam_policy_document" "invoke_function" {
  statement {
    actions   = ["lambda:InvokeFunction"]
    resources = flatten([for arn in var.function_arns : [arn, "${arn}:*"]])
  }
}

resource "aws_iam_role_policy" "this" {
  count = var.create ? 1 : 0

  name   = "invoke-function"
  role   = aws_iam_role.this[0].id
  policy = data.aws_iam_policy_document.invoke_function.json
}
