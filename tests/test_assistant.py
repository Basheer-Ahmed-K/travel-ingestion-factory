from pathlib import Path

import json

import pytest

from factory.assistant import AssistantConfigError, build_serialized_space, check_answer, load_assistant

ROOT = Path(__file__).resolve().parents[1]
ACFG = load_assistant(ROOT)


def test_business_questions_route_to_certified_answers():
    assert ACFG.match("How many pipelines failed?").id == "runs_failed"
    assert ACFG.match("what's the value at risk by source").id == "value_at_risk"
    assert ACFG.match("which steps were retried?").id == "retries"
    assert ACFG.match("Which source has the most quarantined records?").id == "quarantine_by_source"
    assert ACFG.match("tell me a joke") is None


def test_genie_space_definition_meets_api_rules():
    space = json.loads(build_serialized_space(ACFG, "demo"))
    tables = [t["identifier"] for t in space["data_sources"]["tables"]]
    assert tables == sorted(tables) and all(t.startswith("demo.") for t in tables)
    ids = [q["id"] for q in space["config"]["sample_questions"]] + \
          [q["id"] for q in space["instructions"]["example_question_sqls"]] + \
          [t["id"] for t in space["instructions"]["text_instructions"]]
    assert len(ids) == len(set(ids)) and all(len(i) == 32 and int(i, 16) >= 0 for i in ids)
    assert len(space["instructions"]["text_instructions"]) == 1
    assert "{catalog}" not in json.dumps(space)


def test_certified_sql_must_be_read_only(tmp_path):
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "assistant.yml").write_text(
        "certified_questions:\n  - id: x\n    question: q\n    sql: DELETE FROM t\n", encoding="utf-8")
    with pytest.raises(AssistantConfigError, match="read-only"):
        load_assistant(tmp_path)


def test_answer_check_compares_genie_result_with_certified_values():
    cq = next(c for c in ACFG.certified if c.id == "open_incidents")
    expected = [{"priority": "P1", "open_incidents": 2}, {"priority": "P2", "open_incidents": 3}]
    assert check_answer(cq, expected, ["priority", "n"], [["P1", "2"], ["P2", "3"]])[0]
    assert not check_answer(cq, expected, ["priority", "n"], [["P1", "2"], ["P2", "4"]])[0]
    held = next(c for c in ACFG.certified if c.id == "held_dates")
    assert check_answer(held, [], [], [])[0]
    assert check_answer(held, [], ["blocked_dates_count", "blocked_business_dates"], [["0", "[]"]])[0]
    assert check_answer(held, [], ["blocked", "n", "first", "last"], [["NO", "0", None, None]])[0]
    assert not check_answer(held, [], ["business_date"], [["2026-12-18"]])[0]
    assert not check_answer(held, [], ["blocked", "n"], [["YES", "1"]])[0]


def test_answer_check_ignores_null_certified_values():
    cq = next(c for c in ACFG.certified if c.id == "retries")
    expected = [{"step_id": "bronze_ingest", "source_id": "booking_updates", "error_class": "TRANSIENT"},
                {"step_id": "bronze_ingest", "source_id": "booking_updates", "error_class": None}]
    assert check_answer(cq, expected, ["step_id", "source_id", "error_class"],
                        [["bronze_ingest", "booking_updates", "TRANSIENT"]])[0]
    assert not check_answer(cq, expected, ["step_id", "source_id", "error_class"],
                            [["bronze_ingest", "booking_updates", "PERMANENT"]])[0]
