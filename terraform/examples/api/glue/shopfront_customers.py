"""shopfront's custom silver job (custom = true on customers in shopfront.tf).

A custom job gets the same arguments as the shared job (--pipeline_config, --mode,
--partition_date, --bronze_root, --warehouse) and silver_glue.zip on --extra-py-files, so it can
reuse the shared reader, merge and quarantine (docs/silver/design.md S1). This one runs the shared
logic unchanged: replace main() with what config cannot express, such as merging duplicate
customers by e-mail.
"""

import sys

from silver.job import main

main(sys.argv[1:])
