# Building block: a source's Step Functions role, created or brought in. A created role may
# invoke the functions its state machines run and nothing else; a role brought in gets nothing
# attached.

variable "name" {
  description = "Name of the created role (<function_name>-states)."
  type        = string
}

variable "create" {
  description = "Create the role: the caller's create_state_machine_role and a state machine that needs it. False with existing_role_arn null: no role (role_arn is null)."
  type        = bool
}

variable "existing_role_arn" {
  description = "The role brought in (with create = false). Nothing is attached to it."
  type        = string
  default     = null
}

variable "function_arns" {
  description = "Functions the state machines invoke: the created role may invoke them (and their versions and aliases) and nothing else."
  type        = list(string)
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
}
