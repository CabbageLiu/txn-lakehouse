# ===== PART 1: header, arguments, table names, audit/alert helpers (Step 6) =====
"""Transaction pipeline (Databricks Free Edition, serverless).
staging -> guarded land -> bronze (Auto Loader, availableNow) -> silver (foreachBatch MERGE + table-driven DQ + quarantine)
-> gold (CDF-driven replaceWhere) -> dq_checks; monitor on a clock. One file, one --step per job task.
Steps: init load_ref land bronze bronze_hist silver gold dq_checks monitor quarantine_replay gen_hist optimize archive backfill."""
import argparse, json, os, re, sys, shutil, datetime as _dt
from pyspark.sql import SparkSession, functions as F, Window

spark = SparkSession.builder.getOrCreate()
ap = argparse.ArgumentParser()
for k, d in [("step", ""), ("catalog", ""), ("pfx", "test_"), ("run_id", "0"), ("dq_max_quarantine_pct", "1.0"),
             ("max_files", ""), ("scale_rows", "0"), ("chunks", "10"), ("chunk_from", "0"), ("chunk_to", ""),
             ("batch", "all"), ("require_manifest", "false"), ("max_file_mb", "512"), ("freshness_sla_min", "1440"), ("stall_min", "30"),
             ("gold_dates", ""), ("src_path", ""), ("start_date", ""), ("end_date", ""), ("max_window_days", "7"), ("older_than_days", "7"), ("max_bytes_per_trigger", "1g"),
             ("file_warn_pct", "20"), ("amount_scale", "4"), ("fail_after_moves", "0")]:
    ap.add_argument("--" + k, default=d)
a = ap.parse_args()
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd())
sys.path.insert(0, os.getcwd())
from txn import contract as _contract, locks as _locks   # noqa: E402
spark.conf.set("spark.sql.session.timeZone", "UTC")   # event_date contract = UTC date of event_ts (L5)
if a.batch != "all" and not re.fullmatch(r"batch_\d{6}", a.batch):
    raise SystemExit(f"bad --batch {a.batch!r} (expected batch_NNNNNN)")
_gd = [d.strip() for d in a.gold_dates.split(",") if d.strip()]
for _d in _gd:
    _dt.date.fromisoformat(_d)   # L9: reject anything that is not an ISO date before it reaches SQL
CAT, PFX, RUN = a.catalog, a.pfx, a.run_id
N = lambda sch, t: f"{CAT}.{PFX}{sch}.{t}"
BRONZE, SILVER, QUAR = N("bronze", "transactions_raw"), N("silver", "transactions"), N("silver", "transactions_quarantine")
G_ACC, G_MER = N("gold", "account_daily"), N("gold", "merchant_daily")
AUDIT, PROG, RULES_T, MERCH, STG = N("ops", "pipeline_audit"), N("ops", "gold_progress"), N("ops", "dq_rules"), N("ref", "merchants"), N("ops", f"stg_silver_{a.run_id}")
MANIFEST, ALERTS, KEYIDX = N("ops", "file_manifest"), N("ops", "alerts"), N("ops", "txn_key_index")
VOLB = f"/Volumes/{CAT}/{PFX}ops"
LANDING, LANDING_HIST, CHK = f"{VOLB}/landing/txns/", f"{VOLB}/landing_hist/", f"{VOLB}/chk"
STAGING, REJECTED, ARCHIVE = f"{VOLB}/landing_staging/txns/", f"{VOLB}/rejected/txns/", f"{VOLB}/archive/txns/"
LOCKS, CURLIM = N("ops", "locks"), N("ref", "currency_limits")
EXPECTED_RULES = {"RESCUED_DATA", "NULL_TXN_ID", "NULL_ACCOUNT_ID", "NULL_EVENT_TS", "AMOUNT_NONPOSITIVE", "AMOUNT_OVER_CAP", "BAD_CURRENCY",
                  "FUTURE_EVENT_TS", "UNKNOWN_MERCHANT", "BAD_VERSION", "STALE_EVENT_TS", "AMOUNT_PRECISION"}
EXPECTED_BRONZE_COLS = {"txn_id", "account_id", "merchant_id", "amount", "currency", "event_ts", "version", "_rescued_data",
                        "_source_file", "_file_mod_ts", "_ingest_ts", "_batch_id", "_ingest_date"}
BUSINESS = ["txn_id", "account_id", "merchant_id", "amount", "currency", "event_ts", "version"]
# v2: bronze keeps more scale than silver so sub-cent input is visible (AMOUNT_PRECISION) instead of silently rounded; prod default 4
HINTS = _contract.bronze_hints(a.amount_scale)   # default scale 4 (F1); bronze schema is frozen in schemaLocation: changing it needs a schema reset or a fresh prefix
STEP_NAMES = ("init", "load_ref", "land", "bronze", "bronze_hist", "silver", "gold", "dq_checks", "monitor",
              "quarantine_replay", "gen_hist", "optimize", "archive", "backfill")
REFDATA = f"{VOLB}/refdata/"


def audit(task, layer, sbatch, status="SUCCESS", **kw):
    row = dict(job_run_id=str(RUN), task_key=task, layer=layer, stream_batch_id=int(sbatch), status=status,
               rows_in=int(kw.get("rows_in", 0)), rows_dup_dropped=int(kw.get("dups", 0)), rows_quarantined=int(kw.get("quar", 0)),
               rows_inserted=int(kw.get("ins", 0)), rows_updated=int(kw.get("upd", 0)), operation_metrics=json.dumps(kw.get("om", {}), default=str))
    print("[AUDIT]", json.dumps(row))
    spark.createDataFrame([row]).withColumn("ts", F.current_timestamp()).select(
        "ts", "job_run_id", "task_key", "layer", "stream_batch_id", "status", "rows_in", "rows_dup_dropped", "rows_quarantined",
        "rows_inserted", "rows_updated", "operation_metrics").write.mode("append").saveAsTable(AUDIT)


def alert(severity, code, detail):
    print(f"[ALERT] {severity} {code} {detail}")
    spark.createDataFrame([(str(RUN), severity, code, str(detail)[:2000])], "job_run_id string, severity string, code string, detail string") \
        .withColumn("ts", F.current_timestamp()).select("ts", "job_run_id", "severity", "code", "detail").write.mode("append").saveAsTable(ALERTS)


def last_hist(table):
    r = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").select("version", "operation", "operationMetrics").first()
    return {"version": r["version"], "op": r["operation"], **dict(r["operationMetrics"] or {})}


# ===== PART 2: init (DDL) and load_ref (Step 6, Step 7) =====
def init():
    for s in ("bronze", "silver", "gold", "ops", "ref"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CAT}.{PFX}{s}")
    for v in ("landing", "landing_hist", "chk", "landing_staging", "rejected", "archive", "refdata"):
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {CAT}.{PFX}ops.{v}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {MERCH} (merchant_id BIGINT, name STRING)")   # filled by step load_ref from refdata/*.csv
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER} (txn_id STRING NOT NULL, account_id BIGINT, merchant_id BIGINT, amount DECIMAL(18,2),
        currency STRING, event_ts TIMESTAMP, event_date DATE, version INT, _source_file STRING, _batch_id INT, _ingest_ts TIMESTAMP,
        _silver_updated_ts TIMESTAMP) CLUSTER BY (event_date, account_id)
        TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.targetFileSize'='{{TFS}}')""".replace("{TFS}", "1mb"))
    for cn, ce in (("amount_positive", "amount > 0"), ("currency_valid", "currency IN ('TWD','USD','JPY','EUR','HKD')"), ("version_present", "version IS NOT NULL")):
        try:
            spark.sql(f"ALTER TABLE {SILVER} ADD CONSTRAINT {cn} CHECK ({ce})")
        except Exception as e:
            print(f"constraint {cn} exists?", str(e)[:120])
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {QUAR} (txn_id STRING, raw_record STRING, dq_reasons ARRAY<STRING>, primary_reason STRING,
        _rescued_data STRING, _source_file STRING, _batch_id INT, _ingest_ts TIMESTAMP, stream_batch_id BIGINT, quarantined_ts TIMESTAMP, quarantine_date DATE,
        _row_hash STRING)""")
    if "_row_hash" not in spark.table(QUAR).columns:
        spark.sql(f"ALTER TABLE {QUAR} ADD COLUMNS (_row_hash STRING)")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {MANIFEST} (path STRING, batch STRING, file_name STRING, sha256 STRING, size BIGINT, row_count BIGINT,
        status STRING, reason STRING, land_run_id STRING, ingest_run_id STRING, bronze_rows BIGINT, landed_ts TIMESTAMP, ingested_ts TIMESTAMP)""")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {ALERTS} (ts TIMESTAMP, job_run_id STRING, severity STRING, code STRING, detail STRING)")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {KEYIDX} (txn_id STRING, event_date DATE) CLUSTER BY (txn_id)")
    if spark.table(KEYIDX).limit(1).count() == 0:
        spark.sql(f"INSERT INTO {KEYIDX} SELECT txn_id, min(event_date) FROM {SILVER} GROUP BY txn_id")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {G_ACC} (event_date DATE, account_id BIGINT, currency STRING, txn_count BIGINT, total_amount DECIMAL(38,2)) CLUSTER BY (event_date)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {G_MER} (event_date DATE, merchant_id BIGINT, currency STRING, txn_count BIGINT, total_amount DECIMAL(38,2)) CLUSTER BY (event_date)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {AUDIT} (ts TIMESTAMP, job_run_id STRING, task_key STRING, layer STRING, stream_batch_id BIGINT, status STRING,
        rows_in BIGINT, rows_dup_dropped BIGINT, rows_quarantined BIGINT, rows_inserted BIGINT, rows_updated BIGINT, operation_metrics STRING)""")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {PROG} (consumer STRING, last_version BIGINT, updated_ts TIMESTAMP)")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {RULES_T} (priority INT, reason_code STRING, pass_expr STRING, action STRING, enabled BOOLEAN)""")
    rules = [(1, "RESCUED_DATA", "_rescued_data IS NULL"), (2, "NULL_TXN_ID", "txn_id IS NOT NULL"), (3, "NULL_ACCOUNT_ID", "account_id IS NOT NULL"),
             (4, "NULL_EVENT_TS", "event_ts IS NOT NULL"), (5, "AMOUNT_NONPOSITIVE", "amount > 0"), (6, "AMOUNT_OVER_CAP", "amount < coalesce(_cap, 1000000)"),
             (7, "BAD_CURRENCY", "currency IN ('TWD','USD','JPY','EUR','HKD')"), (8, "FUTURE_EVENT_TS", "event_ts <= _ingest_ts + INTERVAL 1 DAY"),
             (9, "UNKNOWN_MERCHANT", "m.merchant_id IS NOT NULL"), (10, "BAD_VERSION", "version IS NOT NULL AND version >= 1"),
             (11, "STALE_EVENT_TS", "event_ts >= _ingest_ts - INTERVAL 400 DAYS"), (12, "AMOUNT_PRECISION", "amount = round(amount, 2)")]
    spark.createDataFrame([(p, c, e, "QUARANTINE", True) for p, c, e in rules], "priority int, reason_code string, pass_expr string, action string, enabled boolean") \
        .createOrReplaceTempView("_rules_seed")
    spark.sql(f"""MERGE INTO {RULES_T} t USING _rules_seed s ON t.reason_code = s.reason_code
                  WHEN MATCHED AND t.pass_expr <> s.pass_expr THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {CURLIM} (currency STRING, max_amount DECIMAL(18,2))")
    spark.sql(f"""MERGE INTO {CURLIM} t USING (SELECT * FROM VALUES ('TWD', 1000000.00), ('USD', 50000.00), ('EUR', 50000.00), ('HKD', 400000.00), ('JPY', 5000000.00) AS v(currency, max_amount)) s
                  ON t.currency = s.currency WHEN NOT MATCHED THEN INSERT *""")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {LOCKS} (name STRING, owner STRING, acquired_ts TIMESTAMP)")
    spark.sql(f"DELETE FROM {LOCKS} WHERE owner IS NULL AND name NOT IN ({','.join(repr(n) for n in _locks.LOCK_NAMES)})")
    spark.sql(_locks.seed_sql(LOCKS))   # one row per lock name; acquire = conditional UPDATE (F5)
    if "resolved_ts" not in spark.table(QUAR).columns:
        spark.sql(f"ALTER TABLE {QUAR} ADD COLUMNS (resolved_ts TIMESTAMP)")


def load_ref():
    """Upsert ref.merchants from every CSV in the refdata volume (header: merchant_id,name). Idempotent MERGE:
    re-running, or adding a late file (merchants_late.csv), only inserts/updates what changed."""
    df = spark.read.option("header", "true").schema("merchant_id BIGINT, name STRING").csv(REFDATA + "*.csv")
    bad = df.where("merchant_id IS NULL").count()
    if bad:
        raise Exception(f"load_ref: {bad} rows with an empty/non-numeric merchant_id in {REFDATA}")
    df.dropDuplicates(["merchant_id"]).createOrReplaceTempView("_ref_m")
    spark.sql(f"""MERGE INTO {MERCH} t USING _ref_m s ON t.merchant_id = s.merchant_id
                  WHEN MATCHED AND NOT (t.name <=> s.name) THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    n = spark.table(MERCH).count()
    print(f"[LOAD_REF] ref.merchants rows = {n}")
    audit("load_ref", "ref", 0, rows_in=n)


# ===== PART 3: locks and the guarded land step (Step 9) =====
def lock(name, stale_hours=3):
    """Single writer per step (land, bronze, silver, gold). Conditional UPDATE on a pre-seeded row: two racing UPDATEs of the
    same row conflict in Delta, so at most one sees num_affected_rows = 1 (F5). A conflict exception = someone else won."""
    try:
        n = spark.sql(_locks.acquire_sql(LOCKS, name, RUN, stale_hours)).first()[0]
    except Exception as e:
        if "Concurrent" not in str(e) and "CONCURRENT" not in str(e):
            raise
        n = 0
    if not _locks.acquired(n):
        o = spark.sql(f"SELECT owner, acquired_ts, count(*) OVER () c FROM {LOCKS} WHERE name = '{name}'").first()
        if o is None:
            raise Exception(f"lock row {name} missing: run txn_admin step=init")
        alert("ERROR", "LOCK_HELD", f"{name} held by run {o['owner']} since {o['acquired_ts']} (rows={o['c']}, affected={n})")
        raise Exception(f"lock {name} held by {o['owner']}")


def unlock(name):
    spark.sql(_locks.release_sql(LOCKS, name, RUN))
    if name == "silver":
        for t in (STG, N("ops", f"stg_quar_{RUN}")):
            spark.sql(f"DROP TABLE IF EXISTS {t}")


def _move(src, dst):
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    try:
        from databricks.sdk.runtime import dbutils
        dbutils.fs.mv(src, dst)
    except ImportError:
        shutil.move(src, dst)


def _manifest_rows(rows):
    df = spark.createDataFrame(rows, "path string, batch string, file_name string, sha256 string, size bigint, row_count bigint, status string, reason string")
    df = (df.withColumn("land_run_id", F.lit(str(RUN))).withColumn("ingest_run_id", F.lit(None).cast("string")).withColumn("bronze_rows", F.lit(None).cast("bigint"))
            .withColumn("landed_ts", F.current_timestamp()).withColumn("ingested_ts", F.lit(None).cast("timestamp")))
    df.createOrReplaceTempView("_land_rows")
    spark.sql(f"""MERGE INTO {MANIFEST} t USING _land_rows s ON t.path = s.path AND t.sha256 = s.sha256 AND t.status = s.status
                  WHEN NOT MATCHED THEN INSERT *""")


def _reconcile_landing():
    """F6 / review B N1: rows left in status 'landing' by an interrupted land step: move finished -> landed; file still in
    staging -> keep the intent row (plan_batch resumes the move); neither -> ERROR. Parameterised SQL (N2); one bad row
    never blocks the rest."""
    from txn.guard import reconcile_decision
    for r in spark.sql(f"SELECT path, batch, file_name FROM {MANIFEST} WHERE status = 'landing'").collect():
        try:
            d = reconcile_decision(os.path.exists(r["path"]), os.path.exists(os.path.join(STAGING, r["batch"], r["file_name"])))
            print(f"[LAND] reconcile {r['path']} -> {d}")
            if d == "landed":
                spark.sql(f"UPDATE {MANIFEST} SET status = 'landed', reason = 'reconciled_after_crash' WHERE path = :p AND status = 'landing'", args={"p": r["path"]})
            elif d == "lost":
                spark.sql(f"UPDATE {MANIFEST} SET status = 'lost', reason = 'landing_row_without_file' WHERE path = :p AND status = 'landing'", args={"p": r["path"]})
                alert("ERROR", "LANDING_FILE_LOST", f"{r['path']} has a 'landing' manifest row but neither copy exists")
        except Exception as e:
            alert("ERROR", "LANDING_RECONCILE_FAILED", f"{r['path']!r}: {type(e).__name__}: {str(e)[:200]}")


def land():
    """Staging -> landing guard. sha256 dedup against ops.file_manifest; producer manifest check; HOLD = stays in staging + ERROR alert;
    the task itself does not fail on a held/broken batch (dq_checks fails the run on ERROR alerts). Crash-safe: intent rows
    ('landing') for EVERY file of the batch are written before the first move; each is flipped to 'landed' after its move;
    an interrupted batch is resumed on the next run (F6 + review B N1)."""
    from txn.guard import plan_batch, batch_seen
    os.makedirs(STAGING, exist_ok=True)
    lock("land")
    try:
        _reconcile_landing()
        known = {r[0] for r in spark.sql(f"SELECT DISTINCT sha256 FROM {MANIFEST} WHERE status IN ('landed','ingested','archived')").collect()}
        resume = {}
        for r in spark.sql(f"SELECT batch, sha256 FROM {MANIFEST} WHERE status = 'landing'").collect():
            resume.setdefault(r["batch"], set()).add(r["sha256"])
        in_flight = set().union(*resume.values()) if resume else set()
        seen_batches = {r[0] for r in spark.sql(f"SELECT DISTINCT batch FROM {MANIFEST} WHERE status IN ('landing','landed','ingested','archived')").collect()}
        batches = sorted(b for b in os.listdir(STAGING) if b.startswith("batch_")) if a.batch == "all" else [a.batch]
        held, failed, rows, moves = [], [], [], 0
        for b in batches:
            try:
                p = plan_batch(os.path.join(STAGING, b), batch_seen(b, seen_batches, LANDING, ARCHIVE), known | (in_flight - resume.get(b, set())),   # other batches' in-flight hashes count as known (F6)
                               require_manifest=a.require_manifest.lower() == "true", max_file_bytes=int(float(a.max_file_mb) * 1024 * 1024),
                               resume_hashes=resume.get(b, set()))
                print(f"[LAND] {b} {p['action']} {p['reason']} manifest={p['manifest']}")
                for sev, code, det in p["alerts"]:
                    alert(sev, code, det)
                if p["action"] == "NOT_READY":
                    continue
                to_land = [f for f in p["files"] if f["decision"] == "land"]
                if to_land:   # intent rows for the whole batch BEFORE the first move (N1)
                    in_flight |= {f["sha256"] for f in to_land}   # C2(b): later batches in this run see these as known
                    _manifest_rows([(os.path.join(LANDING, b, f["name"]), b, f["name"], f["sha256"], f["size"], f["rows"], "landing", f["reason"]) for f in to_land])
                for f in to_land:
                    dst = os.path.join(LANDING, b, f["name"])
                    if os.path.exists(dst) and not os.path.exists(f["path"]):
                        pass   # already moved by an earlier interrupted run (crash between move and status flip)
                    else:
                        _move(f["path"], dst)
                    spark.sql(f"UPDATE {MANIFEST} SET status = 'landed' WHERE path = :p AND status = 'landing'", args={"p": dst})
                    known.add(f["sha256"]); seen_batches.add(b); moves += 1
                    if int(a.fail_after_moves) and moves >= int(a.fail_after_moves):
                        raise RuntimeError(f"FAULT_INJECTION after {moves} move(s) (test hook --fail_after_moves)")
                for f in p["files"]:
                    if f["decision"] == "reject" and f["reason"] == "already_landed" and f["sha256"] in resume.get(b, set()) \
                            and os.path.exists(os.path.join(LANDING, b, f["name"])) and not os.path.exists(os.path.join(REJECTED, b, f["name"])):
                        dst = os.path.join(LANDING, b, f["name"])   # C2: own intent row already in landing (crash after move) -> flip, do not reject
                        spark.sql(f"DELETE FROM {MANIFEST} WHERE path = :p AND status = 'landing'", args={"p": f["path"]})
                        spark.sql(f"UPDATE {MANIFEST} SET status = 'landed' WHERE path = :p AND status = 'landing'", args={"p": dst})
                        continue
                    if f["decision"] == "land":
                        continue
                    if f["decision"] == "reject":
                        dst = os.path.join(REJECTED, b, f["name"]); _move(f["path"], dst); status = "rejected"
                    else:
                        dst, status = f["path"], f["decision"] if f["decision"] != "hold" else "held"
                    rows.append((dst, b, f["name"], f["sha256"], f["size"], f["rows"], status, f["reason"]))
                if p["action"] == "HOLD":
                    held.append(b)
                elif p["action"] in ("LAND", "SKIP"):
                    shutil.rmtree(os.path.join(STAGING, b), ignore_errors=True)   # markers only left
            except Exception as e:   # F4: one broken batch must not block the others
                failed.append(b)
                alert("ERROR", "LAND_BATCH_FAILED", f"{b!r}: {type(e).__name__}: {str(e)[:300]}")
        if rows:
            _manifest_rows(rows)
        audit("land", "land", 0, status="HOLD" if (held or failed) else "SUCCESS", rows_in=len(rows), om={"batches": batches, "held": held, "failed": failed})
    finally:
        unlock("land")


# ===== PART 4: bronze: Auto Loader with availableNow (Step 10) =====
def _mark_ingested(t0=None):
    # not keyed on this attempt's start time: a retried micro-batch keeps the FIRST attempt's batch timestamp as _ingest_ts
    spark.sql(f"""MERGE INTO {MANIFEST} m USING (SELECT regexp_replace(_source_file, '^dbfs:', '') path, count(*) n FROM {BRONZE}
                  WHERE _ingest_ts >= (SELECT min(landed_ts) - INTERVAL 1 HOUR FROM {MANIFEST} WHERE status = 'landed') GROUP BY 1) b
                  ON m.path = b.path AND m.status = 'landed'
                  WHEN MATCHED THEN UPDATE SET status = 'ingested', ingest_run_id = '{RUN}', bronze_rows = b.n, ingested_ts = current_timestamp()""")


def _bronze_stream(fmt, path, sub, extra=None):
    r = (spark.readStream.format("cloudFiles").option("cloudFiles.format", fmt)
         .option("cloudFiles.schemaLocation", f"{CHK}/{sub}/schema").option("cloudFiles.schemaHints", HINTS)
         .option("cloudFiles.schemaEvolutionMode", "addNewColumns"))
    if a.max_files:
        r = r.option("cloudFiles.maxFilesPerTrigger", a.max_files)
    if a.max_bytes_per_trigger:
        r = r.option("cloudFiles.maxBytesPerTrigger", a.max_bytes_per_trigger)
    s = (r.load(path).select("*", F.col("_metadata.file_path").alias("_source_file"), F.col("_metadata.file_modification_time").alias("_file_mod_ts"),
                              F.current_timestamp().alias("_ingest_ts"))
         .withColumn("_batch_id", F.coalesce(F.expr("try_cast(nullif(regexp_extract(_source_file, 'batch_(\\\\d+)', 1), '') AS INT)"), F.lit(0)))
         .withColumn("_ingest_date", F.current_date()))
    t0 = spark.sql("SELECT CAST(current_timestamp() - INTERVAL 1 SECOND AS STRING)").first()[0]
    lock("bronze")
    try:
        q = s.writeStream.option("checkpointLocation", f"{CHK}/{sub}/checkpoint").option("mergeSchema", "true").trigger(availableNow=True).toTable(BRONZE)
        q.awaitTermination()
        n = sum(int(p.get("numInputRows", 0)) for p in (q.recentProgress or []))
        _mark_ingested(t0)
    finally:
        unlock("bronze")
    audit("bronze", "bronze", 0, rows_in=n)


def bronze():
    _bronze_stream("json", LANDING, "bronze_txn_json")


def bronze_hist():
    _bronze_stream("parquet", LANDING_HIST, "bronze_txn_hist")


# ===== PART 5: silver: foreachBatch MERGE + DQ + quarantine (Step 11) =====
def silver_batch(bdf, batch_id):
    s = bdf.sparkSession
    rules = [r for r in spark.table(RULES_T).where("enabled").orderBy("priority").collect()]
    missing = EXPECTED_RULES - {r["reason_code"] for r in rules}
    if missing:
        alert("ERROR", "DQ_RULES_MISSING", sorted(missing))
        raise Exception(f"dq_rules missing/disabled: {sorted(missing)} (refusing to run with weaker rules)")
    merchants = s.table(MERCH).select(F.col("merchant_id").alias("_m_id"))
    caps = s.table(CURLIM).select(F.col("currency").alias("_c_ccy"), F.col("max_amount").alias("_cap"))
    df = bdf.join(F.broadcast(merchants), bdf["merchant_id"] == F.col("_m_id"), "left")
    df = df.join(F.broadcast(caps), df["currency"] == F.col("_c_ccy"), "left")
    kidx = s.table(KEYIDX).select(F.col("txn_id").alias("_k_id"), F.col("event_date").alias("_k_date"))
    df = df.join(kidx, df["txn_id"] == F.col("_k_id"), "left")
    reasons = [F.when(~F.coalesce(F.expr(r["pass_expr"].replace("m.merchant_id", "_m_id")), F.lit(False)), F.lit(r["reason_code"])) for r in rules]
    reasons.append(F.when(F.col("_k_date").isNotNull() & (F.col("_k_date") != F.to_date("event_ts")), F.lit("KEY_DATE_CONFLICT")))
    df = df.withColumn("dq_reasons", F.filter(F.array(*reasons), lambda x: x.isNotNull()))
    bcols = [c for c in bdf.columns]
    rescued_clean = F.expr("to_json(map_filter(from_json(_rescued_data, 'map<string,string>'), (k, v) -> k != '_file_path'))")
    hcols = [F.expr(_contract.ROW_HASH_AMOUNT_SQL).alias("amount") if c == "amount" else F.col(c) for c in BUSINESS]
    row_hash = F.sha2(F.to_json(F.struct(*hcols, rescued_clean.alias("_r"))), 256)   # scale-independent amount (F2)
    bad = df.where(F.size("dq_reasons") > 0)
    n_in = bdf.count()
    raw_cols = [c for c in BUSINESS + ["_rescued_data", "_source_file", "_batch_id"] if c in bcols]   # contract columns only (no surprise PII)
    qsrc = (bad.select("txn_id", F.to_json(F.struct(*[F.col(c) for c in raw_cols])).alias("raw_record"), "dq_reasons", F.col("dq_reasons")[0].alias("primary_reason"),
                       "_rescued_data", "_source_file", "_batch_id", "_ingest_ts", F.lit(batch_id).cast("bigint").alias("stream_batch_id"),
                       F.current_timestamp().alias("quarantined_ts"), F.current_date().alias("quarantine_date"), row_hash.alias("_row_hash"), F.lit(None).cast("timestamp").alias("resolved_ts"))
            .withColumn("_qrn", F.row_number().over(Window.partitionBy("_row_hash").orderBy("_source_file"))).where("_qrn = 1").drop("_qrn"))
    qstg = N("ops", f"stg_quar_{RUN}")
    qsrc.write.mode("overwrite").saveAsTable(qstg)
    n_bad = s.table(qstg).count()
    if n_bad:
        # content-keyed: the same bad row from a replayed / renamed / re-ingested file is not added again (replaces txnAppId)
        s.sql(f"""MERGE INTO {QUAR} t USING {qstg} q ON t.txn_id <=> q.txn_id AND t._row_hash = q._row_hash
                  WHEN NOT MATCHED THEN INSERT *""")
    n_conf = s.table(qstg).where("array_contains(dq_reasons, 'KEY_DATE_CONFLICT')").count() if n_bad else 0
    if n_conf:
        alert("WARN", "KEY_DATE_CONFLICT", f"{n_conf} rows reuse a txn_id already in silver on another event_date (quarantined)")
    if n_bad:
        pf = (df.groupBy("_source_file").agg(F.count("*").alias("n"), F.sum(F.when(F.size("dq_reasons") > 0, 1).otherwise(0)).alias("b"))
                .where(f"n >= 10 AND 100.0 * b / n > {float(a.file_warn_pct)}").collect())
        if pf:
            alert("WARN", "FILE_QUARANTINE_RATE", [(r["_source_file"].split("/")[-2] + "/" + r["_source_file"].split("/")[-1], r["b"], r["n"]) for r in pf][:20])
    # conservation: every bronze row of the batch is either good or bad (catches NULL dq_reasons and join fan-out)
    n_good_raw, n_bad_raw = df.where(F.size("dq_reasons") == 0).count(), bad.count()
    if n_in != n_good_raw + n_bad_raw:
        audit("silver", "silver", batch_id, status="CONSERVATION_FAILED", rows_in=n_in, quar=n_bad_raw)
        alert("ERROR", "CONSERVATION", f"stream batch {batch_id}: rows_in {n_in} != good {n_good_raw} + bad {n_bad_raw}")
        raise Exception(f"conservation failed: {n_in} != {n_good_raw} + {n_bad_raw}")
    if n_in and 100.0 * n_bad_raw / n_in > float(a.dq_max_quarantine_pct):   # raw count: repeated bad rows are not diluted (L4)
        pct = 100.0 * n_bad_raw / n_in
        audit("silver", "silver", batch_id, status="GATE_FAILED", rows_in=n_in, quar=n_bad_raw)
        alert("ERROR", "DQ_GATE", f"stream batch {batch_id}: quarantine pct {pct:.2f} > {a.dq_max_quarantine_pct}; silver NOT written, checkpoint not advanced")
        raise Exception(f"DQ gate: quarantine pct {pct:.2f} > {float(a.dq_max_quarantine_pct)} (pre-commit; silver untouched)")
    w = Window.partitionBy("txn_id").orderBy(F.col("version").desc(), F.col("event_ts").desc(), F.col("_source_file").desc())
    good = df.where(F.size("dq_reasons") == 0)
    n_good = good.count()
    src = (good.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
           .select("txn_id", "account_id", "merchant_id", F.col("amount").cast("decimal(18,2)").alias("amount"), "currency", "event_ts", F.to_date("event_ts").alias("event_date"), "version",
                   "_source_file", "_batch_id", "_ingest_ts", F.current_timestamp().alias("_silver_updated_ts")))
    dates = [r[0].isoformat() for r in src.select("event_date").distinct().collect()]
    if not dates:
        audit("silver", "silver", batch_id, rows_in=n_in, quar=n_bad); return
    dl = ",".join(f"DATE'{d}'" for d in sorted(dates))
    tgt = s.table(SILVER).where(f"event_date IN ({dl})").select("txn_id", F.col("version").alias("_t_ver"), F.col("amount").alias("_t_amt"),
                                                               F.col("event_ts").alias("_t_ts"), F.col("account_id").alias("_t_acc"), F.col("merchant_id").alias("_t_mer"), F.col("currency").alias("_t_ccy"))
    src = src.join(tgt, "txn_id", "left")
    vc = src.where("version = _t_ver AND NOT (amount <=> _t_amt AND event_ts <=> _t_ts AND account_id <=> _t_acc AND merchant_id <=> _t_mer AND currency <=> _t_ccy)").count()
    if vc:
        alert("WARN", "VERSION_CONFLICT", f"{vc} rows carry an existing (txn_id, version) with a different payload; ignored (contract: a correction must bump version)")
    src = src.where("_t_ver is null or version > _t_ver").drop("_t_ver", "_t_amt", "_t_ts", "_t_acc", "_t_mer", "_t_ccy")
    src.write.mode("overwrite").saveAsTable(STG)
    n_src = s.table(STG).count()
    n_unique = good.select("txn_id").distinct().count()
    dups = n_good - n_unique
    if n_src == 0:
        audit("silver", "silver", batch_id, rows_in=n_in, quar=n_bad, dups=dups, om={"skipped": "no-op batch"}); return
    mdates = [r[0].isoformat() for r in s.table(STG).select("event_date").distinct().collect()]
    ml = ",".join(f"DATE'{d}'" for d in sorted(mdates))
    # key index first (L1): a crash between the two MERGEs must not leave silver keys missing from the index
    s.sql(f"""MERGE INTO {KEYIDX} k USING (SELECT txn_id, min(event_date) event_date FROM {STG} GROUP BY txn_id) s ON k.txn_id = s.txn_id
              WHEN NOT MATCHED THEN INSERT *""")
    s.sql(f"""MERGE INTO {SILVER} t USING {STG} s ON t.txn_id = s.txn_id AND t.event_date IN ({ml})
              WHEN MATCHED AND s.version > t.version THEN UPDATE SET *
              WHEN NOT MATCHED THEN INSERT *""")
    m = last_hist(SILVER)
    audit("silver", "silver", batch_id, rows_in=n_in, quar=n_bad, dups=dups, ins=m.get("numTargetRowsInserted", 0), upd=m.get("numTargetRowsUpdated", 0),
          om={k: v for k, v in m.items() if k.startswith(("numTarget", "numSource", "scan", "rewrite", "execution", "version"))})


def silver():
    lock("silver")
    rs = spark.readStream.option("skipChangeCommits", "true")   # bronze erasure/cleanup must not poison the stream
    if a.max_files:
        rs = rs.option("maxFilesPerTrigger", a.max_files)
    if a.max_bytes_per_trigger:
        rs = rs.option("maxBytesPerTrigger", a.max_bytes_per_trigger)
    try:
        q = (rs.table(BRONZE).writeStream.foreachBatch(silver_batch).option("checkpointLocation", f"{CHK}/silver_txn/checkpoint")
             .trigger(availableNow=True).start())   # inside try: a start error must not leak the lock (review B L3)
        q.awaitTermination()   # v2: the DQ gate runs inside silver_batch BEFORE the silver MERGE (pre-commit)
    finally:
        unlock("silver")


# ===== PART 6: gold: CDF-driven recompute (Step 12) =====
def gold():
    lock("gold")
    try:
        _gold()
    finally:
        unlock("gold")


def _gold():
    cur = spark.sql(f"DESCRIBE HISTORY {SILVER} LIMIT 1").first()["version"]
    r = spark.table(PROG).where("consumer='gold'").first()
    last = r["last_version"] if r else None
    forced = [d.strip() for d in a.gold_dates.split(",") if d.strip()]
    if last is not None and last >= cur and not forced:
        print("NOOP: no new silver versions"); audit("gold", "gold", 0, om={"noop": True}); return
    start = (last + 1) if last is not None else 0
    dates = []
    if last is None or last < cur:
        try:
            dates = [x[0].isoformat() for x in spark.sql(f"SELECT DISTINCT event_date FROM table_changes('{SILVER}', {start}, {cur}) WHERE _change_type IN ('insert','update_postimage','delete','update_preimage')").collect()]
        except Exception as e:
            if not forced:
                raise Exception(f"gold: CDF read failed from v{start} ({str(e)[:200]}); rerun with gold_dates=<window> (e.g. after RESTORE)")
            print("gold: CDF read failed, using forced gold_dates only:", str(e)[:200])
    dates = sorted(set(dates) | set(forced))
    if dates:
        dl = ",".join(f"DATE'{d}'" for d in sorted(dates))
        s2 = spark.read.option("versionAsOf", cur).table(SILVER).where(f"event_date IN ({dl})")   # same snapshot as progress (L8)
        d2 = s2.groupBy("txn_id").count().where("count > 1").count()
        if d2:
            alert("ERROR", "SILVER_DUP_KEYS", f"{d2} duplicate txn_id in dates {dates}; gold NOT published")
            raise Exception(f"gold: {d2} duplicate keys in silver for {dates}; refusing to publish")
        (s2.groupBy("event_date", "account_id", "currency").agg(F.count("*").alias("txn_count"), F.sum("amount").cast("decimal(38,2)").alias("total_amount"))
           .write.mode("overwrite").option("replaceWhere", f"event_date IN ({dl})").saveAsTable(G_ACC))
        (s2.groupBy("event_date", "merchant_id", "currency").agg(F.count("*").alias("txn_count"), F.sum("amount").cast("decimal(38,2)").alias("total_amount"))
           .write.mode("overwrite").option("replaceWhere", f"event_date IN ({dl})").saveAsTable(G_MER))
    spark.sql(f"""MERGE INTO {PROG} t USING (SELECT 'gold' consumer, {cur} last_version, current_timestamp() updated_ts) s ON t.consumer=s.consumer
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    audit("gold", "gold", 0, rows_in=len(dates), om={"dates": dates, "silver_version": cur, "from_version": start, "trigger_silver_version_param": cur})


# ===== PART 7: dq_checks and monitor (Step 13) =====
def dq_checks():
    dup = spark.sql(f"SELECT count(*) - count(DISTINCT txn_id) d FROM {SILVER}").first()["d"]
    p1 = spark.sql(f"""SELECT count(*) c FROM ((SELECT event_date, account_id, currency, count(*) n, sum(amount) a FROM {SILVER} GROUP BY ALL)
                EXCEPT (SELECT event_date, account_id, currency, txn_count, total_amount FROM {G_ACC}))""").first()["c"]
    p2 = spark.sql(f"""SELECT count(*) c FROM ((SELECT event_date, account_id, currency, txn_count, total_amount FROM {G_ACC})
                EXCEPT (SELECT event_date, account_id, currency, count(*), sum(amount) FROM {SILVER} GROUP BY ALL))""").first()["c"]
    p3 = spark.sql(f"""SELECT count(*) c FROM ((SELECT event_date, merchant_id, currency, count(*) n, sum(amount) a FROM {SILVER} GROUP BY ALL)
                EXCEPT (SELECT event_date, merchant_id, currency, txn_count, total_amount FROM {G_MER}))""").first()["c"]
    p4 = spark.sql(f"""SELECT count(*) c FROM ((SELECT event_date, merchant_id, currency, txn_count, total_amount FROM {G_MER})
                EXCEPT (SELECT event_date, merchant_id, currency, count(*), sum(amount) FROM {SILVER} GROUP BY ALL))""").first()["c"]
    # file reconciliation (bronze rows per landed file vs manifest row_count), last 2 ingest days
    rec = spark.sql(f"""WITH b AS (SELECT regexp_replace(_source_file, '^dbfs:', '') path, count(*) n FROM {BRONZE}
                         WHERE _ingest_date >= current_date() - 2 AND _source_file LIKE '%/landing/txns/%' GROUP BY 1)
                        SELECT coalesce(m.path, b.path) path, m.row_count, b.n, m.status FROM b FULL OUTER JOIN
                         (SELECT replace(path, '/archive/txns/', '/landing/txns/') path, row_count, 'ingested' status FROM {MANIFEST}
                          WHERE status IN ('ingested', 'archived') AND ingested_ts >= current_date() - 2) m ON m.path = b.path   -- archive keeps bronze's landing path
                        WHERE m.path IS NULL OR b.path IS NULL OR m.row_count <> b.n""").collect()
    lost = [r for r in rec if r["status"] == "ingested" and (r["n"] or 0) < r["row_count"]]
    extra = [r for r in rec if r["status"] == "ingested" and (r["n"] or 0) > r["row_count"]]
    orphan = [r for r in rec if r["status"] is None]
    if lost:
        alert("ERROR", "FILE_ROWS_LOST", [(r["path"], r["row_count"], r["n"]) for r in lost][:20])
    if extra:
        alert("WARN", "BRONZE_ROWS_EXCEED_MANIFEST", [(r["path"], r["row_count"], r["n"]) for r in extra][:20])
    if orphan:
        alert("WARN", "UNMANIFESTED_FILE", [r["path"] for r in orphan][:20])
    sys.path.insert(0, os.getcwd())
    from txn.guard import file_facts
    ow = []
    for r in spark.sql(f"SELECT path, sha256, ingested_ts FROM {MANIFEST} WHERE status = 'ingested' AND path LIKE '%/landing/txns/%'").collect():
        try:   # review B L4: archive may move the file meanwhile; only re-hash files modified after ingest
            if r["ingested_ts"] is not None and os.path.getmtime(r["path"]) <= r["ingested_ts"].timestamp():
                continue
            if file_facts(r["path"])["sha256"] != r["sha256"]:
                ow.append(r["path"])
        except FileNotFoundError:
            continue
    if ow:
        alert("ERROR", "LANDED_FILE_OVERWRITTEN", f"{ow[:20]} changed after ingest; Auto Loader will NOT re-read them (send corrections as NEW files with version+1)")
    drift = sorted(set(spark.table(BRONZE).columns) - EXPECTED_BRONZE_COLS)
    if drift:
        alert("WARN", "SCHEMA_DRIFT", f"bronze has columns not in contract: {drift}")
    print(f"[DQ_CHECKS] dup_keys={dup} acc_parity={p1}/{p2} mer_parity={p3}/{p4} lost={len(lost)} extra={len(extra)} orphan={len(orphan)} drift={drift}")
    audit("dq_checks", "dq", 0, om={"dup_keys": dup, "gold_parity_fwd": p1, "gold_parity_rev": p2, "mer_parity_fwd": p3, "mer_parity_rev": p4,
                                     "files_lost": len(lost), "files_extra": len(extra), "files_orphan": len(orphan), "schema_drift": drift})
    n_err = spark.sql(f"SELECT count(*) FROM {ALERTS} WHERE job_run_id = '{RUN}' AND severity = 'ERROR'").first()[0]
    if dup or p1 or p2 or p3 or p4 or lost or ow or n_err:
        raise Exception(f"dq_checks failed dup={dup} acc={p1}/{p2} mer={p3}/{p4} lost={len(lost)} error_alerts_this_run={n_err}")


def monitor():
    """Scheduled, independent of file arrival (catches 'nothing happened'): freshness SLA, landed-but-not-ingested stall, held batches."""
    errs = []
    age = spark.sql(f"SELECT (unix_timestamp(current_timestamp()) - unix_timestamp(max(_ingest_ts))) / 60.0 FROM {BRONZE}").first()[0]
    if age is None or age > float(a.freshness_sla_min):
        errs.append(("FRESHNESS_SLA", f"bronze last ingest {age if age is None else round(age, 1)} min ago > SLA {a.freshness_sla_min} min"))
    st = spark.sql(f"""SELECT count(*) c, min(landed_ts) t FROM {MANIFEST} WHERE status = 'landed'
                       AND landed_ts < current_timestamp() - make_interval(0, 0, 0, 0, 0, {int(a.stall_min)}, 0)""").first()
    if st["c"]:
        errs.append(("INGEST_STALLED", f"{st['c']} landed files not ingested for > {a.stall_min} min (oldest {st['t']}); trigger paused or job failing?"))
    h = spark.sql(f"SELECT collect_set(batch) b FROM {MANIFEST} WHERE status = 'held'").first()["b"]
    pending = sorted(b for b in os.listdir(STAGING) if b.startswith("batch_")) if os.path.isdir(STAGING) else []
    if h and set(h) & set(pending):
        errs.append(("BATCH_HELD", f"held batches still in staging: {sorted(set(h) & set(pending))}"))
    ready_old = []
    for b in pending:
        m = os.path.join(STAGING, b, "_SUCCESS")
        if os.path.exists(m) and (_dt.datetime.now().timestamp() - os.path.getmtime(m)) / 60.0 > float(a.stall_min) and b not in (h or []):
            ready_old.append(b)
    if ready_old:
        errs.append(("STAGING_BACKLOG", f"ready batches not landed for > {a.stall_min} min: {ready_old[:20]} (trigger paused or land failing?)"))
    for code, det in errs:
        alert("ERROR", code, det)
    audit("monitor", "ops", 0, om={"bronze_age_min": age, "errors": [c for c, _ in errs]})
    if errs:
        raise Exception(f"monitor: {[c for c, _ in errs]}")


# ===== PART 8: quarantine_replay (Step 18) =====
def quarantine_replay():
    """Re-evaluate unresolved quarantine rows with the CURRENT rules/ref data (e.g. merchant onboarded late).
    Passing rows MERGE into silver through silver_batch (same version guard); they are marked resolved; gold picks them up via CDF."""
    schema = _contract.replay_schema(a.amount_scale)   # amount at BRONZE scale: 12.3450 must stay 12.3450, not re-round to 12.35 (F2)
    q = spark.table(QUAR).where("resolved_ts IS NULL AND _rescued_data IS NULL")
    df = (q.select(F.from_json("raw_record", schema).alias("r"), F.col("_ingest_ts").alias("_ingest_ts")).select("r.*", "_ingest_ts")
            .withColumn("_file_mod_ts", F.lit(None).cast("timestamp")).withColumn("_ingest_date", F.current_date()))
    n = df.count()
    a.dq_max_quarantine_pct = "100"     # replay set is mostly still-bad by definition; the gate is for fresh data
    lock("silver")
    try:
        before = spark.table(SILVER).count()
        silver_batch(df, -1)
        after = spark.table(SILVER).count()
        hl = ", ".join(f"{_contract.ROW_HASH_AMOUNT_SQL} AS amount" if c == "amount" else c for c in BUSINESS)
        spark.sql(f"""MERGE INTO {QUAR} t USING (SELECT sha2(to_json(struct({hl}, CAST(NULL AS STRING) AS _r)), 256) h FROM {SILVER}
                      WHERE txn_id IN (SELECT txn_id FROM {QUAR} WHERE resolved_ts IS NULL)) s
                      ON t._row_hash = s.h AND t.resolved_ts IS NULL WHEN MATCHED THEN UPDATE SET resolved_ts = current_timestamp()""")
    finally:
        unlock("silver")
    audit("quarantine_replay", "silver", -1, rows_in=n, ins=after - before)
    gold()


# ===== PART 9: gen_hist: 10M history generator (Step 19) =====
def gen_hist():
    """History generator ON the workspace: chunked parquet (one write per chunk). ids 0..scale_rows-1, 90 days from 2026-09-01."""
    total, chunks = int(a.scale_rows), int(a.chunks)
    per = total // chunks
    c_to = int(a.chunk_to) if a.chunk_to else chunks
    for c in range(int(a.chunk_from), c_to):
        out = f"{LANDING_HIST}chunk_{c:03d}/"
        lo = c * per
        df = spark.range(lo, lo + per, 1, 8)
        h = F.abs(F.xxhash64("id"))
        d = (df.select(F.concat(F.lit("T"), F.lpad((F.col("id") + 1_000_000_000).cast("string"), 12, "0")).alias("txn_id"),
                       (h % 2_000_000 + 1).cast("long").alias("account_id"), (F.abs(F.xxhash64("id", F.lit("m"))) % 50000 + 1).cast("long").alias("merchant_id"),
                       (((F.abs(F.xxhash64("id", F.lit("a"))) % 2_000_000) / 100.0) + 1.0).cast(f"decimal(18,{int(a.amount_scale)})").alias("amount"),   # same type as the bronze hint, or Auto Loader rescues every row
                       F.element_at(F.array(*[F.lit(x) for x in ["TWD", "TWD", "TWD", "USD", "JPY", "EUR", "HKD"]]), (h % 7 + 1).cast("int")).alias("currency"),
                       (F.lit("2026-09-01 00:00:00").cast("timestamp") + F.expr("make_interval(0,0,0,0,0,0,CAST(id * 7776000.0 / %d + abs(xxhash64(id,'j')) %% 3600 AS DECIMAL(18,0)))" % total)).alias("event_ts"),
                       F.lit(1).alias("version")))
        d.write.mode("overwrite").parquet(out)
        print(f"[GEN_HIST] chunk {c} rows {per} -> {out}")


# ===== PART 10: optimize (Step 20) =====
def optimize():
    for t in (SILVER, G_ACC, G_MER):
        spark.sql(f"OPTIMIZE {t}")
    audit("optimize", "ops", 0)


# ===== PART 11: archive and backfill (Step 21) =====
def archive():
    """Move landing batches whose files are ALL ingested and older than N days to the archive volume (keeps the watched
    folder small: file-arrival trigger limit, listing cost). Auto Loader already recorded them; nothing is re-read."""
    days = int(a.older_than_days)
    rows = spark.sql(f"""SELECT batch FROM {MANIFEST} WHERE path LIKE '%/landing/txns/%' GROUP BY batch
                         HAVING min(CASE WHEN status = 'ingested' THEN 1 ELSE 0 END) = 1
                         AND max(ingested_ts) <= current_timestamp() - make_interval(0, 0, 0, {days}, 0, 0, 0)""").collect()
    moved = []
    for r in rows:
        src = os.path.join(LANDING, r["batch"])
        if os.path.isdir(src):
            for f in os.listdir(src):
                _move(os.path.join(src, f), os.path.join(ARCHIVE, r["batch"], f))
            shutil.rmtree(src, ignore_errors=True); moved.append(r["batch"])
    if moved:
        spark.sql(f"""UPDATE {MANIFEST} SET status = 'archived', path = replace(path, '/landing/txns/', '/archive/txns/')
                      WHERE array_contains(split(:batches, ','), batch) AND status = 'ingested' AND path LIKE '%/landing/txns/%'""",
                  args={"batches": ",".join(moved)})   # parameterised (review C C6)
    print(f"[ARCHIVE] moved {moved}")
    audit("archive", "ops", 0, rows_in=len(moved), om={"moved": moved})


def backfill():
    """Re-load a bounded date window from a source path through the SAME silver_batch (DQ, quarantine MERGE, gate, MERGE), then recompute gold for it."""
    s0, e0 = _dt.date.fromisoformat(a.start_date), _dt.date.fromisoformat(a.end_date)
    days = (e0 - s0).days + 1
    if days < 1 or days > int(a.max_window_days):
        raise Exception(f"BACKFILL window {a.start_date}..{a.end_date} = {days} days; allowed 1..{a.max_window_days} (no writes done)")
    src = (spark.read.option("recursiveFileLookup", "true").parquet(a.src_path).where(f"to_date(event_ts) BETWEEN DATE'{s0}' AND DATE'{e0}'")
           .select(*BUSINESS, F.lit(None).cast("string").alias("_rescued_data"), F.col("_metadata.file_path").alias("_source_file"),
                   F.col("_metadata.file_modification_time").alias("_file_mod_ts"), F.current_timestamp().alias("_ingest_ts"),
                   F.lit(0).alias("_batch_id"), F.current_date().alias("_ingest_date")))
    lock("silver")
    try:
        silver_batch(src, -int(s0.strftime("%Y%m%d")))
    finally:
        unlock("silver")
    a.gold_dates = ",".join((s0 + _dt.timedelta(days=i)).isoformat() for i in range(days))
    gold()


# ===== PART 99: dispatcher - ALWAYS keep this part LAST in the file (Step 6) =====
if __name__ == "__main__":
    _fn = globals().get(a.step)
    if a.step not in STEP_NAMES or not callable(_fn):
        raise SystemExit(f"step {a.step!r} is not defined yet: paste its part into src/pipeline_job.py (known steps: {STEP_NAMES})")
    _fn()
