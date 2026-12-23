"""Template for a custom silver job (`silver = { custom = { script = ... } }`).

A custom job gets the shared job's arguments (--pipeline_config, --mode, --partition_date,
--bronze_root, --warehouse) and silver_glue.zip on --extra-py-files, so it can reuse the shared
reader, merge and quarantine. This one runs the shared logic unchanged: put what config cannot
express before or around the call. Do not drop silver_glue.zip from --extra-py-files.
The guide is docs/custom.md.
"""

import sys

from silver.job import main

main(sys.argv[1:])
