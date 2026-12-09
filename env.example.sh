# FILE: env.example.sh
# Copy this file to env.sh (env.sh is git-ignored), fill in the values, then in EVERY new terminal run:  source env.sh
# No secrets go in here: the CLI keeps your login in its own profile (Step 2).
export DATABRICKS_CONFIG_PROFILE=REPLACE_ME      # the CLI profile name you created in Step 2
export CATALOG=REPLACE_ME                        # Step 1: the Unity Catalog catalog you create yourself
export PFX=dev_                              # schema prefix: dev_ -> dev_bronze, dev_silver, dev_gold, dev_ops, dev_ref
export WH=REPLACE_WITH_WAREHOUSE_ID          # Step 3: your SQL warehouse id (16 hex characters)
export BUNDLE_VAR_catalog="$CATALOG"         # the bundle reads its variables from these two
export BUNDLE_VAR_pfx="$PFX"
