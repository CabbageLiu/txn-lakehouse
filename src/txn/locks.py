# FILE: src/txn/locks.py
"""Single-writer locks: one pre-seeded row per name, acquired with a conditional UPDATE.
UPDATE vs UPDATE on the same row always conflicts in Delta, so at most one writer sees num_affected_rows = 1."""
LOCK_NAMES = ("land", "bronze", "silver", "gold")


def seed_sql(table):
    vals = ", ".join(f"('{n}')" for n in LOCK_NAMES)
    return (f"MERGE INTO {table} t USING (SELECT name, CAST(NULL AS STRING) owner, CAST(NULL AS TIMESTAMP) acquired_ts FROM VALUES {vals} AS v(name)) s "
            f"ON t.name = s.name WHEN NOT MATCHED THEN INSERT *")


def acquire_sql(table, name, run, stale_hours):
    return (f"UPDATE {table} SET owner = '{run}', acquired_ts = current_timestamp() WHERE name = '{name}' "
            f"AND (owner IS NULL OR owner = '{run}' OR acquired_ts < current_timestamp() - INTERVAL {int(stale_hours)} HOURS)")


def release_sql(table, name, run):
    return f"UPDATE {table} SET owner = NULL, acquired_ts = NULL WHERE name = '{name}' AND owner = '{run}'"


def acquired(num_affected_rows):
    return int(num_affected_rows) == 1
