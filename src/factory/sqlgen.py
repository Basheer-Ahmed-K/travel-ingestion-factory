"""Metadata -> SQL. Every generated statement is deterministic and safe to re-run (idempotent).

Record dispositions (each Bronze row ends in exactly one):
  INSERTED, UPDATED       applied to Silver (MERGE, sequence-guarded)
  UNCHANGED               same key and same content already in Silver
  SUPERSEDED              an equal-or-newer version exists (late / out-of-order) - kept in Bronze only
  DUPLICATE_IN_BATCH      exact copy of another row in the same file
  DUPLICATE_REPLAY        record already delivered in an earlier file/batch (file resend)
  QUARANTINED             failed at least one quarantine rule - kept in silver.quarantine with reasons
"""
from __future__ import annotations

import json
import math
from datetime import date, datetime
from typing import Any, Iterable

from .config import FactoryConfig, GoldModel, Source

DISPOSITIONS = ("INSERTED", "UPDATED", "UNCHANGED", "SUPERSEDED", "DUPLICATE_IN_BATCH", "DUPLICATE_REPLAY", "QUARANTINED")
NOT_EVALUATED = "('DUPLICATE_IN_BATCH', 'DUPLICATE_REPLAY')"


def lit(value: Any) -> str:
    """Render a Python value as a Databricks SQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return "NULL" if math.isnan(value) or math.isinf(value) else repr(value)
    if isinstance(value, datetime):
        return f"TIMESTAMP'{value.replace(tzinfo=None).isoformat(sep=' ')}'"
    if isinstance(value, date):
        return f"DATE'{value.isoformat()}'"
    if isinstance(value, (list, tuple)):
        return ("array(" + ", ".join(lit(v) for v in value) + ")") if value else "CAST(array() AS ARRAY<STRING>)"
    if isinstance(value, dict):
        value = json.dumps(value, default=str)
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


def q(name: str) -> str:
    return f"`{name}`"


def raw(col: str) -> str:
    return q(f"__raw_{col}")


def in_list(values: Iterable[Any]) -> str:
    return ", ".join(lit(v) for v in values)


def date_list(dates: Iterable[date | str]) -> str:
    return ", ".join(f"DATE'{d}'" for d in dates)


def insert_values(table: str, columns: list[str], rows: list[dict[str, Any]]) -> str | None:
    if not rows:
        return None
    tuples = ",\n".join("(" + ", ".join(lit(r.get(c)) for c in columns) + ")" for r in rows)
    return f"INSERT INTO {table} ({', '.join(columns)}) VALUES\n{tuples}"


# --------------------------------------------------------------------------------------------- DDL
OPS_TABLES: dict[str, str] = {
    "source_registry": "source_id STRING, description STRING, owner STRING, role STRING, format STRING, path STRING, "
                       "load_type STRING, criticality STRING, freshness_sla_hours INT, keys STRING, sequence_by STRING, "
                       "contract STRING, config_hash STRING, synced_at TIMESTAMP",
    "dq_rule_registry": "source_id STRING, rule_id STRING, dimension STRING, on_fail STRING, expr STRING, "
                        "description STRING, origin STRING, tolerance DOUBLE, synced_at TIMESTAMP",
    "contract_overrides": "source_id STRING, column_name STRING, data_type STRING, request_id STRING, "
                          "approved_by STRING, approved_at TIMESTAMP, active BOOLEAN",
    "pipeline_runs": "run_id STRING, run_mode STRING, as_of TIMESTAMP, triggered_by STRING, executor STRING, "
                     "config_hash STRING, started_at TIMESTAMP, ended_at TIMESTAMP, status STRING, params STRING, summary STRING",
    "step_runs": "run_id STRING, step_id STRING, source_id STRING, layer STRING, attempt INT, status STRING, "
                 "error_class STRING, error_message STRING, started_at TIMESTAMP, ended_at TIMESTAMP, duration_s DOUBLE, "
                 "rows_in BIGINT, rows_out BIGINT, metrics STRING",
    "run_log": "ts TIMESTAMP, run_id STRING, level STRING, step_id STRING, source_id STRING, event STRING, details STRING",
    "batch_commits": "source_id STRING, batch_id STRING, layer STRING, run_id STRING, committed_at TIMESTAMP",
    "record_ledger": "source_id STRING, record_key STRING, record_hash STRING, source_file STRING, business_date DATE, "
                     "batch_id STRING, dup_rank INT, disposition STRING, dq_errors ARRAY<STRING>, "
                     "dq_warnings ARRAY<STRING>, is_late BOOLEAN, run_id STRING, processed_at TIMESTAMP",
    "batch_metrics": "run_id STRING, source_id STRING, source_file STRING, business_date DATE, rows_total BIGINT, "
                     "inserted BIGINT, updated BIGINT, unchanged BIGINT, superseded BIGINT, duplicate_in_batch BIGINT, "
                     "duplicate_replay BIGINT, quarantined BIGINT, late_rows BIGINT, warn_rows BIGINT, avg_amount DOUBLE, "
                     "sum_amount DOUBLE, quarantined_amount DOUBLE, duplicate_amount DOUBLE, bronze_rows BIGINT, "
                     "drift_values BIGINT, drift_columns STRING, conservation_ok BOOLEAN, computed_at TIMESTAMP",
    "dq_results": "run_id STRING, source_id STRING, source_file STRING, business_date DATE, rule_id STRING, "
                  "dimension STRING, on_fail STRING, failed_count BIGINT, total_count BIGINT, fail_rate DOUBLE, "
                  "tolerance DOUBLE, status STRING, details STRING, checked_at TIMESTAMP",
    "gold_publish_state": "model_id STRING, business_date DATE, status STRING, reason STRING, run_id STRING, updated_at TIMESTAMP",
    "anomaly_scores": "run_id STRING, source_id STRING, source_file STRING, business_date DATE, anomaly_score DOUBLE, "
                      "max_abs_z DOUBLE, iforest_score DOUBLE, iforest_flag BOOLEAN, is_anomaly BOOLEAN, "
                      "top_features STRING, features STRING, history_n INT, method STRING, scored_at TIMESTAMP",
    "model_evaluation": "evaluated_at TIMESTAMP, method STRING, threshold DOUBLE, n_batches INT, n_positive INT, tp INT, "
                        "fp INT, fn INT, tn INT, precision DOUBLE, recall DOUBLE, f1 DOUBLE, details STRING",
    "incidents": "incident_id STRING, run_id STRING, created_at TIMESTAMP, source_id STRING, source_file STRING, "
                 "business_date DATE, category STRING, error_class STRING, title STRING, affected_records BIGINT, "
                 "impact_amount DOUBLE, anomaly_score DOUBLE, risk_score DOUBLE, priority STRING, risk_breakdown STRING, "
                 "evidence STRING, recommended_action STRING, allowed_actions STRING, status STRING, ai_summary STRING, "
                 "ai_probable_cause STRING, ai_error_class STRING, ai_next_action STRING, ai_rationale STRING, "
                 "ai_confidence DOUBLE, ai_insufficient_evidence BOOLEAN, ai_grounded_ratio DOUBLE, "
                 "ai_action_valid BOOLEAN, ai_model STRING, ai_generated_at TIMESTAMP, updated_at TIMESTAMP",
    "action_audit": "event_id STRING, request_id STRING, incident_id STRING, action STRING, event_type STRING, "
                    "actor STRING, params STRING, details STRING, event_ts TIMESTAMP",
    "ai_calls": "call_id STRING, incident_id STRING, run_id STRING, model STRING, prompt_version STRING, prompt_chars INT, "
                "response_chars INT, latency_ms BIGINT, ok BOOLEAN, error STRING, called_at TIMESTAMP",
    "notifications": "notification_id STRING, incident_id STRING, recipient STRING, channel STRING, message STRING, "
                     "created_at TIMESTAMP",
}


def setup_ddl(cfg: FactoryConfig) -> list[str]:
    c = cfg.catalog
    stmts = [
        f"CREATE SCHEMA IF NOT EXISTS {c}.landing COMMENT 'Landing zone volume for inbound feed files'",
        f"CREATE SCHEMA IF NOT EXISTS {c}.bronze COMMENT 'Raw, append-only copy of every delivered record with file lineage'",
        f"CREATE SCHEMA IF NOT EXISTS {c}.silver COMMENT 'Validated, typed, de-duplicated current state plus quarantine'",
        f"CREATE SCHEMA IF NOT EXISTS {c}.gold COMMENT 'Curated business outputs'",
        f"CREATE SCHEMA IF NOT EXISTS {c}.ops COMMENT 'Factory registry, run log, DQ results, incidents and approvals'",
        f"CREATE VOLUME IF NOT EXISTS {c}.landing.inbox COMMENT 'Inbound files, one folder per source'",
    ]
    stmts += [f"CREATE TABLE IF NOT EXISTS {cfg.t('ops', n)} ({cols})" for n, cols in OPS_TABLES.items()]
    stmts.append(
        f"CREATE TABLE IF NOT EXISTS {cfg.t('silver', 'quarantine')} (source_id STRING, record_key STRING, "
        "raw_payload STRING, dq_errors ARRAY<STRING>, dq_warnings ARRAY<STRING>, record_hash STRING, source_file STRING, "
        "business_date DATE, batch_id STRING, quarantined_at TIMESTAMP, status STRING, resolution STRING, "
        "resolved_by STRING, resolved_at TIMESTAMP) COMMENT 'Records held back by quarantine rules, with reasons and raw payload'")
    stmts.append(
        f"CREATE TABLE IF NOT EXISTS {cfg.t('gold', 'destination_daily_revenue')} (booking_date DATE, destination STRING, "
        "country STRING, bookings BIGINT, gross_booking_value DECIMAL(18,2), cancelled_bookings BIGINT, "
        "net_booking_value DECIMAL(18,2), paid_amount DECIMAL(18,2), refunded_amount DECIMAL(18,2), "
        "unmapped_bookings BIGINT, run_id STRING, published_at TIMESTAMP) "
        "COMMENT 'Daily bookings, value, cancellations and cash collected per destination'")
    for src in cfg.sources:
        stmts.append(bronze_ddl(cfg, src))
        stmts.append(silver_ddl(cfg, src))
    return stmts


def bronze_ddl(cfg: FactoryConfig, src: Source) -> str:
    # Schemaless placeholder: COPY INTO (mergeSchema) creates and evolves the raw schema.
    return f"CREATE TABLE IF NOT EXISTS {cfg.t('bronze', src.id)}"


def silver_ddl(cfg: FactoryConfig, src: Source) -> str:
    cols = ", ".join(f"{q(c)} {t.upper()}" for c, t in src.contract.items())
    return (f"CREATE TABLE IF NOT EXISTS {cfg.t('silver', src.id)} ({cols}, _record_hash STRING, _source_file STRING, "
            "_business_date DATE, _batch_id STRING, _ingest_ts TIMESTAMP, _dq_warnings ARRAY<STRING>, _is_late BOOLEAN, "
            f"_silver_updated_at TIMESTAMP) COMMENT {lit('Validated current state of ' + src.id + ': ' + src.description)} "
            "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")


# ------------------------------------------------------------------------------------------ Bronze
def copy_into(cfg: FactoryConfig, src: Source, run_id: str) -> str:
    path = f"{cfg.landing_root}/{src.path}"
    opts = dict(src.format_options)
    opts["mergeSchema"] = "true"
    fopts = ", ".join(f"{lit(k)} = {lit(v)}" for k, v in opts.items())
    return f"""COPY INTO {cfg.t('bronze', src.id)}
FROM (
  SELECT *,
    _metadata.file_path AS _source_file,
    _metadata.file_modification_time AS _file_modified_at,
    try_cast(regexp_extract(_metadata.file_name, '([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1) AS DATE) AS _business_date,
    {lit(run_id)} AS _batch_id,
    current_timestamp() AS _ingest_ts
  FROM {lit(path)}
)
FILEFORMAT = {src.format.upper()}
FORMAT_OPTIONS ({fopts})
COPY_OPTIONS ('mergeSchema' = 'true')"""


def pending_batches(cfg: FactoryConfig, src: Source) -> str:
    return (f"SELECT DISTINCT _batch_id FROM {cfg.t('bronze', src.id)} WHERE _batch_id NOT IN "
            f"(SELECT batch_id FROM {cfg.t('ops', 'batch_commits')} WHERE source_id = {lit(src.id)} AND layer = 'silver')")


# ------------------------------------------------------------------------------------------ Silver
def stage_table(cfg: FactoryConfig, src: Source) -> str:
    return cfg.t("silver", f"stg_{src.id}")


def _out_columns(src: Source) -> list[str]:
    return ([raw(c) for c in src.contract] + [q(c) for c in src.contract] +
            ["_source_file", "_business_date", "_batch_id", "_ingest_ts", "_record_hash", "_dq_errors", "_dq_warnings",
             "_dup_rank", "_is_late"])


def record_key_expr(src: Source) -> str:
    return "concat_ws('|', " + ", ".join(f"coalesce({raw(k)}, '<null>')" for k in src.keys) + ")"


def stage_sql(cfg: FactoryConfig, src: Source, batch_ids: list[str], bronze_columns: list[str]) -> str:
    """Type, validate, de-duplicate and classify every pending Bronze row into exactly one disposition."""
    present = {c.lower() for c in bronze_columns}
    cols = list(src.contract)
    raw_sel = ",\n    ".join(
        (f"CAST({q(c)} AS STRING) AS {raw(c)}" if c in present else f"CAST(NULL AS STRING) AS {raw(c)}") for c in cols)
    hash_expr = "sha2(concat_ws('||', " + ", ".join(f"coalesce({raw(c)}, '<null>')" for c in cols) + "), 256)"
    typed_sel = ",\n    ".join(
        (f"{raw(c)} AS {q(c)}" if t == "string" else f"try_cast({raw(c)} AS {t.upper()}) AS {q(c)}")
        for c, t in src.contract.items())
    rules = src.all_rules()

    def arr(cases: list[str]) -> str:
        return f"filter(array({', '.join(cases)}), x -> x IS NOT NULL)" if cases else "CAST(array() AS ARRAY<STRING>)"

    err_cases = [f"CASE WHEN NOT coalesce(({r.expr}), false) THEN {lit(r.id)} END" for r in rules if r.on_fail == "quarantine"]
    warn_cases = [f"CASE WHEN NOT coalesce(({r.expr}), false) THEN {lit(r.id)} END" for r in rules if r.on_fail == "warn"]
    late = (f"coalesce({q(src.event_time)} < (CAST(_business_date AS TIMESTAMP) - INTERVAL {src.late_after_hours} HOURS), false)"
            if src.event_time else "false")
    batches = in_list(batch_ids)
    keys = ", ".join(q(k) for k in src.keys)
    seq = q(src.sequence_by)
    join_cond = " AND ".join(f"s.{q(k)} = c.{q(k)}" for k in src.keys)
    if src.replay_detection:
        replay_join = (f"LEFT JOIN (SELECT DISTINCT record_hash AS _seen_hash FROM {cfg.t('ops', 'record_ledger')} "
                       f"WHERE source_id = {lit(src.id)} AND batch_id NOT IN ({batches})) h ON h._seen_hash = x._record_hash")
        replay_cond = "(x._xfile_rank > 1 OR h._seen_hash IS NOT NULL)"
    else:
        replay_join, replay_cond = "", "false"
    out = _out_columns(src)
    return f"""CREATE OR REPLACE TABLE {stage_table(cfg, src)} AS
WITH b AS (
  SELECT
    {raw_sel},
    _source_file, _business_date, _batch_id, _ingest_ts
  FROM {cfg.t('bronze', src.id)}
  WHERE _batch_id IN ({batches})
),
t AS (
  SELECT b.*,
    {hash_expr} AS _record_hash,
    {typed_sel}
  FROM b
),
r AS (
  SELECT t.*,
    {arr(err_cases)} AS _dq_errors,
    {arr(warn_cases)} AS _dq_warnings,
    row_number() OVER (PARTITION BY _source_file, _record_hash ORDER BY _ingest_ts) AS _dup_rank,
    {late} AS _is_late
  FROM t
),
x AS (
  SELECT r.*, row_number() OVER (PARTITION BY _record_hash, _dup_rank ORDER BY _business_date, _source_file) AS _xfile_rank
  FROM r
),
p AS (
  SELECT x.*,
    CASE WHEN x._dup_rank > 1 THEN 'DUPLICATE_IN_BATCH'
         WHEN {replay_cond} THEN 'DUPLICATE_REPLAY'
         WHEN size(x._dq_errors) > 0 THEN 'QUARANTINED'
         ELSE 'CANDIDATE' END AS _pre
  FROM x {replay_join}
),
c AS (
  SELECT p.*,
    row_number() OVER (PARTITION BY {keys} ORDER BY {seq} DESC NULLS LAST, _ingest_ts DESC, _source_file DESC) AS _key_rank
  FROM p WHERE _pre = 'CANDIDATE'
),
d AS (
  SELECT c.*,
    CASE WHEN c._key_rank > 1 THEN 'SUPERSEDED'
         WHEN s.{q(src.keys[0])} IS NULL THEN 'INSERTED'
         WHEN s._record_hash = c._record_hash THEN 'UNCHANGED'
         WHEN s.{seq} >= c.{seq} THEN 'SUPERSEDED'
         ELSE 'UPDATED' END AS _disposition
  FROM c LEFT JOIN {cfg.t('silver', src.id)} s ON {join_cond}
)
SELECT {', '.join('d.' + c for c in out)}, d._disposition FROM d
UNION ALL
SELECT {', '.join('p.' + c for c in out)}, p._pre AS _disposition FROM p WHERE p._pre <> 'CANDIDATE'"""


def merge_silver(cfg: FactoryConfig, src: Source) -> str:
    cols = list(src.contract)
    on = " AND ".join(f"t.{q(k)} = s.{q(k)}" for k in src.keys)
    seq = q(src.sequence_by)
    meta = ["_record_hash", "_source_file", "_business_date", "_batch_id", "_ingest_ts", "_dq_warnings", "_is_late"]
    sets = ", ".join([f"t.{q(c)} = s.{q(c)}" for c in cols] + [f"t.{m} = s.{m}" for m in meta] +
                     ["t._silver_updated_at = current_timestamp()"])
    ins_cols = ", ".join([q(c) for c in cols] + meta + ["_silver_updated_at"])
    ins_vals = ", ".join([f"s.{q(c)}" for c in cols] + [f"s.{m}" for m in meta] + ["current_timestamp()"])
    return f"""MERGE INTO {cfg.t('silver', src.id)} t
USING (SELECT * FROM {stage_table(cfg, src)} WHERE _disposition IN ('INSERTED', 'UPDATED')) s
ON {on}
WHEN MATCHED AND (t.{seq} IS NULL OR s.{seq} > t.{seq}) THEN UPDATE SET {sets}
WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_vals})"""


def merge_quarantine(cfg: FactoryConfig, src: Source) -> str:
    payload = ("to_json(named_struct(" + ", ".join(f"{lit(c)}, {raw(c)}" for c in src.contract) +
               "), map('ignoreNullFields', 'false'))")
    return f"""MERGE INTO {cfg.t('silver', 'quarantine')} t
USING (
  SELECT {lit(src.id)} AS source_id, {record_key_expr(src)} AS record_key, {payload} AS raw_payload,
         _dq_errors AS dq_errors, _dq_warnings AS dq_warnings, _record_hash AS record_hash, _source_file AS source_file,
         _business_date AS business_date, _batch_id AS batch_id
  FROM {stage_table(cfg, src)} WHERE _disposition = 'QUARANTINED'
) s
ON t.source_id = s.source_id AND t.record_hash = s.record_hash AND t.source_file = s.source_file
WHEN NOT MATCHED THEN INSERT (source_id, record_key, raw_payload, dq_errors, dq_warnings, record_hash, source_file,
  business_date, batch_id, quarantined_at, status)
VALUES (s.source_id, s.record_key, s.raw_payload, s.dq_errors, s.dq_warnings, s.record_hash, s.source_file,
  s.business_date, s.batch_id, current_timestamp(), 'OPEN')"""


def merge_ledger(cfg: FactoryConfig, src: Source, run_id: str) -> str:
    return f"""MERGE INTO {cfg.t('ops', 'record_ledger')} t
USING (
  SELECT {lit(src.id)} AS source_id, {record_key_expr(src)} AS record_key, _record_hash AS record_hash,
         _source_file AS source_file, _business_date AS business_date, _batch_id AS batch_id, _dup_rank AS dup_rank,
         _disposition AS disposition, _dq_errors AS dq_errors, _dq_warnings AS dq_warnings, _is_late AS is_late
  FROM {stage_table(cfg, src)}
) s
ON t.source_id = s.source_id AND t.batch_id = s.batch_id AND t.source_file = s.source_file
   AND t.record_hash = s.record_hash AND t.dup_rank = s.dup_rank
WHEN NOT MATCHED THEN INSERT (source_id, record_key, record_hash, source_file, business_date, batch_id, dup_rank,
  disposition, dq_errors, dq_warnings, is_late, run_id, processed_at)
VALUES (s.source_id, s.record_key, s.record_hash, s.source_file, s.business_date, s.batch_id, s.dup_rank,
  s.disposition, s.dq_errors, s.dq_warnings, s.is_late, {lit(run_id)}, current_timestamp())"""


def merge_batch_metrics(cfg: FactoryConfig, src: Source, run_id: str, batch_ids: list[str], drift_columns: list[str]) -> str:
    """Per-file disposition counts + Bronze-vs-stage row conservation (the 'no silent data loss' proof)."""
    amt = f"CAST({q(src.amount_column)} AS DOUBLE)" if src.amount_column else "CAST(NULL AS DOUBLE)"
    raw_amt = (f"abs(CAST(try_cast({raw(src.amount_column)} AS DECIMAL(18,4)) AS DOUBLE))"
               if src.amount_column else "CAST(NULL AS DOUBLE)")
    drift_any = " OR ".join(f"{q(c)} IS NOT NULL" for c in drift_columns) if drift_columns else "false"
    valid = "_disposition NOT IN ('QUARANTINED', 'DUPLICATE_IN_BATCH', 'DUPLICATE_REPLAY')"
    counts = ",\n      ".join(f"count_if(_disposition = '{d}') AS {d.lower()}" for d in DISPOSITIONS)
    dsum = " + ".join(f"s.{d.lower()}" for d in DISPOSITIONS)
    drift_label = lit(",".join(drift_columns)) if drift_columns else "NULL"
    cols = ["source_file", "business_date", "rows_total"] + [d.lower() for d in DISPOSITIONS] + [
        "late_rows", "warn_rows", "avg_amount", "sum_amount", "quarantined_amount", "duplicate_amount", "bronze_rows",
        "drift_values"]
    return f"""MERGE INTO {cfg.t('ops', 'batch_metrics')} m
USING (
  WITH s AS (
    SELECT _source_file AS source_file, max(_business_date) AS business_date, count(*) AS rows_total,
      {counts},
      count_if(_is_late) AS late_rows, count_if(size(_dq_warnings) > 0) AS warn_rows,
      avg(CASE WHEN {valid} THEN {amt} END) AS avg_amount,
      sum(CASE WHEN {valid} THEN {amt} END) AS sum_amount,
      sum(CASE WHEN _disposition = 'QUARANTINED' THEN {raw_amt} END) AS quarantined_amount,
      sum(CASE WHEN _disposition IN ('DUPLICATE_IN_BATCH', 'DUPLICATE_REPLAY') THEN {amt} END) AS duplicate_amount
    FROM {stage_table(cfg, src)} GROUP BY _source_file
  ),
  b AS (
    SELECT _source_file AS source_file, count(*) AS bronze_rows, count_if({drift_any}) AS drift_values
    FROM {cfg.t('bronze', src.id)} WHERE _batch_id IN ({in_list(batch_ids)}) GROUP BY _source_file
  )
  SELECT s.*, b.bronze_rows, b.drift_values,
         coalesce(b.bronze_rows = s.rows_total AND s.rows_total = {dsum}, false) AS conservation_ok
  FROM s LEFT JOIN b ON b.source_file = s.source_file
) x
ON m.run_id = {lit(run_id)} AND m.source_id = {lit(src.id)} AND m.source_file = x.source_file
WHEN NOT MATCHED THEN INSERT (run_id, source_id, {', '.join(cols)}, drift_columns, conservation_ok, computed_at)
VALUES ({lit(run_id)}, {lit(src.id)}, {', '.join('x.' + c for c in cols)},
        CASE WHEN x.drift_values > 0 THEN {drift_label} END, x.conservation_ok, current_timestamp())"""


def dq_failures(cfg: FactoryConfig, src: Source) -> str:
    return f"""SELECT source_file, rule_id, count(*) AS failed FROM (
  SELECT _source_file AS source_file, explode(concat(_dq_errors, _dq_warnings)) AS rule_id
  FROM {stage_table(cfg, src)} WHERE _disposition NOT IN {NOT_EVALUATED}
) GROUP BY source_file, rule_id"""


def commit_batches(cfg: FactoryConfig, src: Source, batch_ids: list[str], run_id: str, now: datetime) -> str:
    rows = ", ".join(f"({lit(src.id)}, {lit(b)}, 'silver', {lit(run_id)}, {lit(now)})" for b in batch_ids)
    return f"""MERGE INTO {cfg.t('ops', 'batch_commits')} t
USING (SELECT * FROM VALUES {rows} AS v(source_id, batch_id, layer, run_id, committed_at)) s
ON t.source_id = s.source_id AND t.batch_id = s.batch_id AND t.layer = s.layer
WHEN NOT MATCHED THEN INSERT *"""


# ---------------------------------------------------------------------------------------- Registry
def sync_registry(cfg: FactoryConfig, now: datetime) -> list[str]:
    src_rows = ", ".join(
        "(" + ", ".join([lit(s.id), lit(s.description), lit(s.owner), lit(s.role), lit(s.format), lit(s.path),
                         lit(s.load_type), lit(s.criticality), str(s.freshness_sla_hours), lit(",".join(s.keys)),
                         lit(s.sequence_by), lit(json.dumps(s.contract)), lit(cfg.config_hash), lit(now)]) + ")"
        for s in cfg.sources)
    rule_rows = ", ".join(
        "(" + ", ".join([lit(s.id), lit(r.id), lit(r.dimension), lit(r.on_fail), lit(r.expr), lit(r.description),
                         lit(r.origin), lit(float(r.tolerance)), lit(now)]) + ")"
        for s in cfg.sources for r in s.all_rules())
    return [
        f"""MERGE INTO {cfg.t('ops', 'source_registry')} t
USING (SELECT * FROM VALUES {src_rows} AS v(source_id, description, owner, role, format, path, load_type, criticality,
       freshness_sla_hours, keys, sequence_by, contract, config_hash, synced_at)) s
ON t.source_id = s.source_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE""",
        f"""MERGE INTO {cfg.t('ops', 'dq_rule_registry')} t
USING (SELECT * FROM VALUES {rule_rows} AS v(source_id, rule_id, dimension, on_fail, expr, description, origin,
       tolerance, synced_at)) s
ON t.source_id = s.source_id AND t.rule_id = s.rule_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE""",
    ]


# -------------------------------------------------------------------------------------------- Gold
def render(cfg: FactoryConfig, text: str, run_id: str, dates: list[str] | None = None) -> str:
    out = text.replace("{catalog}", cfg.catalog).replace("{run_id}", run_id)
    if dates is not None:
        out = out.replace("{date_list}", date_list(dates))
    return out


def gold_sql(cfg: FactoryConfig, model: GoldModel, run_id: str, dates: list[str] | None = None) -> str:
    return render(cfg, (cfg.root / model.sql_file).read_text(encoding="utf-8"), run_id, dates)
