# State is remote and locked, one state per environment. The backend is partial on purpose: a
# backend block cannot read variables, so each environment's bucket, key and region are in
# env/<env>.s3.tfbackend and passed at init:
#
#   terraform init -backend-config=env/dev.s3.tfbackend
#
# Switching environment is a re-init with the other file (`-reconfigure`). Until the placeholders
# are replaced `terraform init` fails, on purpose: a fork never falls back to local state. The
# `mise run tf:*` checks initialise with -backend=false.
terraform {
  backend "s3" {
    use_lockfile = true
  }
}
