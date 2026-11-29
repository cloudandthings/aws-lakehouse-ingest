# The lake platform, once per environment: the lake bucket (bronze/, silver/, artifacts/),
# the ECR repositories, the Glue database `silver`, the Glue role(s) and the shared silver
# and maintenance Glue jobs. Every component is created or brought in (create_<x> or
# existing_<x>_name/_arn, exactly one); outputs are the same either way. Pipelines take
# the outputs; nothing here changes per source.
