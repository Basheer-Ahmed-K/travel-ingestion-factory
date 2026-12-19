import json
from pathlib import Path

from factory.config import load_config
from factory.incidents import grounded_ratio, parse_ai_json, risk_score, validate_ai

CFG = load_config(Path(__file__).resolve().parents[1])
EVIDENCE = json.dumps({"batch_metrics": {"rows_total": 342, "quarantined": 24, "quarantined_amount": 13512.4},
                       "incident": {"business_date": "2026-12-18"}})


def test_numbers_cited_by_the_model_must_exist_in_the_evidence():
    assert grounded_ratio("24 of 342 bookings (7.0%) quarantined on 2026-12-18", EVIDENCE) >= 0.8
    assert grounded_ratio("about 9,999 bookings were lost", EVIDENCE) == 0.0


def test_non_allow_listed_action_is_replaced_and_flagged():
    out = validate_ai({"summary": "24 quarantined", "next_action": "DROP_TABLE", "error_class": "source_data",
                       "confidence": 3}, ["ACKNOWLEDGE", "NOTIFY_SOURCE_OWNER"], EVIDENCE, "NOTIFY_SOURCE_OWNER")
    assert out["ai_next_action"] == "NOTIFY_SOURCE_OWNER" and out["ai_action_valid"] is False
    assert out["ai_error_class"] == "SOURCE_DATA" and out["ai_confidence"] == 1.0


def test_model_json_is_parsed_from_fenced_output():
    assert parse_ai_json('```json\n{"summary": "ok"}\n```') == {"summary": "ok"}


def test_risk_is_explainable_and_deterministic_failures_count_as_certain():
    dep = risk_score(CFG, "DEPENDENCY", None, impact=100_000, baseline=200_000, criticality=0.6)
    assert dep["breakdown"]["A_anomaly"] == 1.0 and dep["priority"] == "P1"
    low = risk_score(CFG, "ANOMALY", 10, impact=0, baseline=200_000, criticality=0.3)
    assert low["priority"] == "P3"
