output "state_machine_arn" {
  description = "Drain-loop state machine ARN."
  value       = aws_sfn_state_machine.this.arn
}
