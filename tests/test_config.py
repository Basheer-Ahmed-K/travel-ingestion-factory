from pathlib import Path

import pytest

from factory.config import ConfigError, load_config

ROOT = Path(__file__).resolve().parents[1]


def test_real_metadata_loads_with_contract_derived_rules():
    cfg = load_config(ROOT)
    bookings = cfg.source("bookings")
    ids = {r.id for r in bookings.all_rules()}
    assert {"BOOKINGS_KEY_BOOKING_ID_NOT_NULL", "BOOKINGS_SEQ_UPDATED_AT_NOT_NULL", "BOOKINGS_TYPE_TOTAL_AMOUNT"} <= ids
    assert cfg.source("property_ref").replay_detection is False  # snapshots legitimately repeat rows
    assert cfg.source("bookings").replay_detection is True
    warn = next(r for r in bookings.rules if r.on_fail == "warn")
    quarantine = next(r for r in bookings.rules if r.on_fail == "quarantine")
    assert warn.tolerance == 0.05 and quarantine.tolerance == 0.0


def _write(tmp_path: Path, rule_expr: str, fmt: str = "csv") -> Path:
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "actions.yml").write_text((ROOT / "config" / "actions.yml").read_text(encoding="utf-8"),
                                                     encoding="utf-8")
    (tmp_path / "config" / "sources.yml").write_text(f"""
factory: {{catalog: demo}}
sources:
  - id: bookings
    owner: x@example.com
    format: {fmt}
    path: bookings/
    contract: {{booking_id: bigint, status: string}}
    keys: [booking_id]
    sequence_by: booking_id
    rules:
      - {{id: R1, dimension: validity, expr: "{rule_expr}", on_fail: quarantine}}
""", encoding="utf-8")
    return tmp_path


def test_rule_expression_must_be_a_predicate_not_a_statement(tmp_path):
    with pytest.raises(ConfigError, match="boolean predicate"):
        load_config(_write(tmp_path, "1=1; DROP TABLE demo.silver.bookings"))


def test_unknown_format_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="format 'xml'"):
        load_config(_write(tmp_path, "status IS NOT NULL", fmt="xml"))


def test_approved_override_extends_contract():
    cfg = load_config(ROOT, overrides=[{"source_id": "booking_updates", "column_name": "channel", "data_type": "string"}])
    assert cfg.source("booking_updates").contract["channel"] == "string"
