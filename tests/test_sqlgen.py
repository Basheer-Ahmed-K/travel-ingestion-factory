from pathlib import Path

from factory import sqlgen
from factory.config import load_config

ROOT = Path(__file__).resolve().parents[1]
CFG = load_config(ROOT)


def test_literals_are_escaped():
    assert sqlgen.lit("O'Brien \\ x") == "'O\\'Brien \\\\ x'"
    assert sqlgen.lit(None) == "NULL" and sqlgen.lit(True) == "TRUE" and sqlgen.lit(float("nan")) == "NULL"


def test_stage_sql_classifies_every_row_once_with_rules_from_metadata():
    src = CFG.source("bookings")
    sql = sqlgen.stage_sql(CFG, src, ["run-1"], list(src.contract) + ["_source_file"])
    for rule in src.all_rules():
        assert f"'{rule.id}'" in sql
    # precedence: exact copy in file -> replay -> quarantine -> candidate
    assert sql.index("'DUPLICATE_IN_BATCH'") < sql.index("'DUPLICATE_REPLAY'") < sql.index("'QUARANTINED'")
    assert "record_ledger" in sql  # replay detection against earlier batches
    assert "UNION ALL" in sql and "p._pre <> 'CANDIDATE'" in sql


def test_missing_bronze_column_becomes_null_instead_of_failing():
    src = CFG.source("bookings")
    sql = sqlgen.stage_sql(CFG, src, ["run-1"], [c for c in src.contract if c != "user_id"])
    assert "CAST(NULL AS STRING) AS `__raw_user_id`" in sql


def test_snapshot_sources_skip_replay_detection():
    src = CFG.source("property_ref")
    assert "record_ledger" not in sqlgen.stage_sql(CFG, src, ["run-1"], list(src.contract))


def test_silver_merge_is_sequence_guarded_and_idempotent():
    sql = sqlgen.merge_silver(CFG, CFG.source("booking_updates"))
    assert "s.`updated_at` > t.`updated_at`" in sql
    assert "_disposition IN ('INSERTED', 'UPDATED')" in sql


def test_copy_into_keeps_file_lineage_and_evolves_schema():
    sql = sqlgen.copy_into(CFG, CFG.source("booking_updates"), "run-9")
    assert "_metadata.file_path AS _source_file" in sql
    assert "'run-9' AS _batch_id" in sql and "COPY_OPTIONS ('mergeSchema' = 'true')" in sql
