# A pipeline takes the whole module as its data_source (data_source = module.<source_id>):
# these outputs are the object it reads.

output "source_id" {
  description = "Data source id: the bronze dataset folder and the prefix of its pipelines' names."
  value       = var.source_id
}

output "kind" {
  description = "api or db."
  value       = var.kind
}

output "source_system_name" {
  description = "The source system (default source_id): the pipelines' source_system:<name> tag."
  value       = local.source_system_name
}

output "lake" {
  description = "The lakehouse_platform outputs, as passed in."
  value       = var.lake
}

output "client" {
  description = "kind api: the client the pipelines render into their bronze configs (secret references unresolved). Null without one."
  value       = var.client
}

output "connection" {
  description = "kind db: the connection the pipelines render into their bronze configs (secret references unresolved). Null without one."
  value       = var.connection
}

output "function" {
  description = "The shared bronze function: name, arn, role_arn, timeout_s, memory_mb, architecture, reserved_concurrency, vpc_config (db: subnet_ids, security_group_ids; null for api). Null without a connection (custom-ingestion pipelines only)."
  value = local.bronze == null ? null : {
    name                 = local.bronze.function_name
    arn                  = local.bronze.function_arn
    role_arn             = local.bronze.role_arn
    timeout_s            = local.bronze.timeout_s
    memory_mb            = local.bronze.memory_mb
    architecture         = local.bronze.architecture
    reserved_concurrency = local.bronze.reserved_concurrency
    vpc_config           = try(local.bronze.vpc_config, null)
  }
}

output "parallel_function" {
  description = "kind db: the parallel function the paged-snapshot and windowed-backfill state machines invoke (only they do): name, arn, vpc_config. Unreserved; same image, role and settings as the shared function. Null unless a state machine is built."
  value = try(local.bronze.parallel_function_arn, null) == null ? null : {
    name       = local.bronze.parallel_function_name
    arn        = local.bronze.parallel_function_arn
    vpc_config = local.bronze.parallel_vpc_config
  }
}

output "snapshot_state_machine" {
  description = "kind db: the paged-snapshot state machine (a pipeline's page_size starts it with its _parallel config): arn, max_concurrency (pages in flight). Null unless snapshot_state_machine."
  value = try(local.bronze.snapshot_state_machine_arn, null) == null ? null : {
    arn             = local.bronze.snapshot_state_machine_arn
    max_concurrency = var.snapshot_state_machine.max_concurrency
  }
}

output "backfill_state_machine" {
  description = "kind db: the windowed-backfill state machine (a pipeline's manual backfill with windows starts it with its _parallel config): arn, max_concurrency (windows in flight). Null unless backfill_state_machine."
  value = try(local.bronze.backfill_state_machine_arn, null) == null ? null : {
    arn             = local.bronze.backfill_state_machine_arn
    max_concurrency = var.backfill_state_machine.max_concurrency
  }
}

output "security_group_ids" {
  description = "kind db: the security groups this module created for the shared and parallel functions; allow them in the database's ingress. Empty otherwise."
  value       = compact([try(local.bronze.security_group_id, null), try(local.bronze.parallel_security_group_id, null)])
}

output "drain_loop" {
  description = "The shared drain-loop state machine (split loading; a pipeline with loop = true starts it with its event, and a custom-ingestion pipeline with its function too): arn, role_arn, role_name (the role's name when this module created it, so a custom-ingestion pipeline can grant it invoke on its function; null when brought in). Null without a connection."
  value = local.bronze == null ? null : {
    arn       = local.bronze.loop_state_machine_arn
    role_arn  = local.bronze.state_machine_role_arn
    role_name = local.bronze.state_machine_role_name
  }
}

output "state_machine_role_arn" {
  description = "Role of the data source's state machines, created or brought in (null without a connection)."
  value       = try(local.bronze.state_machine_role_arn, null)
}

output "grants" {
  description = "What the shared function's role was granted, from the data source: S3 prefixes (<bronze_root>/<source_id>, and for api the quarantine folders of its pipelines, <bronze_root>/_quarantine/<source_id>__*) secret ids (the client's or connection's references) and KMS keys (the lake's kms_key_arn and kms_key_arns, kms:Decrypt and kms:GenerateDataKey). Null without a connection."
  value       = try(local.bronze.grants, null)
}

output "max_concurrency" {
  description = "How many ingestions may run against the data source at once (null: unlimited)."
  value       = var.max_concurrency
}

output "pool" {
  description = "The Airflow pool every pipeline's ingest task runs in: name ingest__<source_id>, slots (max_concurrency; -1, Airflow's unlimited, for null), include_deferred (a deferred drain loop holds its slot). Create it in Airflow with these settings."
  value = {
    name             = "ingest__${var.source_id}"
    slots            = coalesce(var.max_concurrency, -1)
    include_deferred = true
  }
}

output "dag_bucket" {
  description = "Default DAG bucket of the pipelines (null: output only)."
  value       = var.dag_bucket
}

output "dag_prefix" {
  description = "Default key prefix of the pipelines' DAG files."
  value       = var.dag_prefix
}

output "airflow" {
  description = "Default DAG settings of the pipelines (defaults filled in)."
  value       = var.airflow
}

output "alarm_actions" {
  description = "Where alarms notify: this module's, and its db pipelines' alarms on the bronze_db EMF metrics of their table."
  value       = var.alarm_actions
}

output "tags" {
  description = "Default tags of the pipelines (theirs merge over these)."
  value       = var.tags
}

output "airflow_policy_json" {
  description = "IAM policy document (JSON) for the Airflow role, which lives outside this repo: lambda:InvokeFunction on the shared function, states:StartExecution on the shared drain loop (db: and the paged-snapshot and windowed-backfill state machines) and states:DescribeExecution on their executions. Not the parallel function: only its state machines invoke it. Null without a connection (nothing to call)."
  value       = local.airflow_policy_json
}

output "function_role_policy_json" {
  description = "IAM policy (JSON) of the shared function's role: exactly the document a created role gets (logs, S3 on the grants' prefixes, secrets, keys), output whether or not the role is created, for the IAM repo to attach to the role it manages (existing_function_role_arn). Null without a connection."
  value       = try(local.bronze.function_role_policy_json, null)
}

output "function_role_managed_policy_arns" {
  description = "Managed policies a created function role gets beside function_role_policy_json (the AWS VPC access policy for a db data source), for the IAM repo to attach too. Empty without a connection."
  value       = try(local.bronze.function_role_managed_policy_arns, [])
}

output "function_role_trust_principal" {
  description = "Service principal the function role's trust policy names (sts:AssumeRole): lambda.amazonaws.com. Null without a connection."
  value       = local.bronze == null ? null : "lambda.amazonaws.com"
}

output "state_machine_role_policy_json" {
  description = "IAM policy (JSON) of the state machines' role: exactly the document a created role gets (lambda:InvokeFunction on the shared function, and for db the parallel function, with their versions and aliases), output whether or not the role is created, for the IAM repo to attach to the role it manages (existing_state_machine_role_arn). A custom-ingestion pipeline's own function is the pipeline's custom_ingest_drain_loop_policy_json. Null without a connection."
  value       = try(local.bronze.state_machine_role_policy_json, null)
}

output "state_machine_role_trust_principal" {
  description = "Service principal the state machine role's trust policy names (sts:AssumeRole): states.amazonaws.com. Null without a connection."
  value       = local.bronze == null ? null : "states.amazonaws.com"
}

output "handoff" {
  description = "Everything the IAM and Airflow repos need for this data source, in one object (docs/handoff.md): function_role and state_machine_role (policy_json, trust_principal; the function role also managed_policy_arns), pool (create it in Airflow, or import its pools.json), airflow_policy_json (for the Airflow role), secret_ids (the secrets that must exist) and security_group_ids (allow them in the database's ingress). Policies are null and the lists empty without a connection."
  value = {
    function_role = {
      policy_json         = try(local.bronze.function_role_policy_json, null)
      managed_policy_arns = try(local.bronze.function_role_managed_policy_arns, [])
      trust_principal     = local.bronze == null ? null : "lambda.amazonaws.com"
    }
    state_machine_role = {
      policy_json     = try(local.bronze.state_machine_role_policy_json, null)
      trust_principal = local.bronze == null ? null : "states.amazonaws.com"
    }
    pool = {
      name             = "ingest__${var.source_id}"
      slots            = coalesce(var.max_concurrency, -1)
      include_deferred = true
    }
    airflow_policy_json = local.airflow_policy_json
    secret_ids          = try(local.bronze.grants.secret_ids, [])
    security_group_ids  = compact([try(local.bronze.security_group_id, null), try(local.bronze.parallel_security_group_id, null)])
  }
}
