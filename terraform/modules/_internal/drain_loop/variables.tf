# Building block: the drain-loop (split-loading) state machine of one Lambda function and its
# failure alarms. It creates no role: the caller passes the role it runs under.

variable "function_name" {
  description = "Name of the function the loop drains; names the state machine (<function_name>-loop) and its alarms."
  type        = string
}

variable "function_arn" {
  description = "ARN of the function the loop invokes, unless the execution input names another in `function` (a custom-ingestion pipeline's)."
  type        = string
}

variable "role_arn" {
  description = "Step Functions role the state machine runs under. It must allow lambda:InvokeFunction on function_arn (and on any function an input names); nothing is attached to it here."
  type        = string

  validation {
    condition     = var.role_arn != null
    error_message = "role_arn is required: the drain loop creates no role."
  }
}

variable "max_loop_iterations" {
  description = "Split-loading loop cap. Reaching it fails the execution (MaxIterationsReached), which alarms."
  type        = number
}

variable "alarm_actions" {
  description = "SNS topic ARNs (or other alarm actions) notified by the failure alarms."
  type        = list(string)
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
}
