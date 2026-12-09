# FILE: src/txn/contract.py
"""Data contract helpers shared by bronze, silver and quarantine replay (pure python)."""
DEFAULT_AMOUNT_SCALE = 4   # bronze keeps sub-cent digits so AMOUNT_PRECISION can see them; silver is DECIMAL(18,2)
# _row_hash must not depend on the bronze decimal scale (12.50 vs 12.5000 are the same business value)
ROW_HASH_AMOUNT_SQL = "CAST(amount AS DECIMAL(38,6))"


def bronze_hints(scale=DEFAULT_AMOUNT_SCALE):
    return f"txn_id STRING, account_id BIGINT, merchant_id BIGINT, amount DECIMAL(18,{int(scale)}), currency STRING, event_ts TIMESTAMP, version INT"


def replay_schema(scale=DEFAULT_AMOUNT_SCALE):
    """Schema to parse quarantine raw_record: amount at the BRONZE scale, never re-rounded to the silver scale."""
    return bronze_hints(scale) + ", _rescued_data STRING, _source_file STRING, _batch_id INT"
