output "state_machine_arn" {
  description = "Drain-loop state machine ARN."
  value       = aws_sfn_state_machine.this.arn
}

output "role_arn" {
  description = "The role the state machine runs under, as passed in."
  value       = aws_sfn_state_machine.this.role_arn
}
